/*
 * eleicao.c - Eleição de coordenador com o algoritmo Bully
 * Sistemas Distribuídos
 *
 * Launcher (pai) cria N nós com fork(); cada nó é um processo com socket
 * UDP próprio e 3 fluxos: receptor, heartbeat e monitor.
 * O maior ID vivo sempre vence.
 *
 * Compilar: gcc -Wall -Wextra -pthread -o eleicao eleicao.c
 * Executar: ./eleicao 5
 *
 * Documentação completa, comandos e exemplos: veja o README.md
 */

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <stdint.h>
#include <errno.h>
#include <unistd.h>
#include <signal.h>
#include <time.h>
#include <pthread.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <sys/wait.h>
#include <sys/prctl.h>
#include <netinet/in.h>
#include <arpa/inet.h>

/* ========================================================================
 * REGIÃO 1: CONSTANTES DE CONFIGURAÇÃO
 * ======================================================================== */

#define MAX_NOS                16      /* número máximo de nós               */
#define PORTA_BASE             5000    /* nó de ID i escuta na porta 5000+i  */

#define HEARTBEAT_INTERVALO_MS 1000    /* líder envia heartbeat a cada 1 s   */
#define HEARTBEAT_TIMEOUT_MS   3000    /* sem heartbeat por 3 s => líder caiu*/
#define MONITOR_INTERVALO_MS   200     /* frequência de checagem do monitor  */
#define ELECTION_TIMEOUT_MS    1000    /* tempo esperando um OK após ELECTION*/
#define COORDINATOR_ESPERA_MS  3000    /* tempo esperando COORDINATOR após OK*/
#define ATRASO_INICIAL_MS      500     /* dá tempo de todos os nós subirem   */

#define LOG_HEARTBEAT_RECEBIDO 0       /* 1 = seguidores logam cada heartbeat*/

/* ========================================================================
 * REGIÃO 2: TIPOS DE MENSAGEM E ESTADO DO NÓ
 * ======================================================================== */

/* Tipos de mensagem trocados entre os nós */
typedef enum {
    MSG_HEARTBEAT   = 1,   /* "estou vivo" (enviado pelo líder)              */
    MSG_ELECTION    = 2,   /* "estou iniciando uma eleição"                  */
    MSG_OK          = 3,   /* "recebi seu ELECTION, tenho ID maior"          */
    MSG_COORDINATOR = 4    /* "eu sou o novo líder"                          */
} tipo_msg_t;

/* Formato da mensagem enviada no datagrama UDP (campos em ordem de rede) */
typedef struct {
    uint32_t tipo;
    uint32_t origem;       /* ID do nó que enviou */
} mensagem_t;

/* Estado de um nó. Os campos abaixo do mutex são compartilhados entre as
 * três threads e só podem ser lidos/escritos com o mutex travado. */
typedef struct {
    int id;                /* meu ID (1..n_nos)                              */
    int n_nos;             /* total de nós do sistema                        */
    int sock;              /* socket UDP                                     */

    pthread_mutex_t mutex;
    int       lider;       /* ID do líder atual (0 = nenhum conhecido)       */
    long long ultimo_hb;   /* instante (ms) do último heartbeat do líder     */
    int       recebi_ok;   /* recebi OK durante a eleição em andamento?      */
    int       em_eleicao;  /* já estou conduzindo uma eleição?               */
    int       pedir_eleicao; /* o receptor pede ao monitor que eleja         */
} estado_t;

/* Cada processo filho tem sua própria cópia desta variável (fork copia a
 * memória), então não há compartilhamento entre nós. */
static estado_t no;

/* ========================================================================
 * REGIÃO 3: UTILITÁRIOS (tempo e log)
 * ======================================================================== */

/* Tempo monotônico em milissegundos (não é afetado por ajuste de relógio) */
static long long agora_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void dormir_ms(int ms)
{
    struct timespec ts = { ms / 1000, (long)(ms % 1000) * 1000000L };
    nanosleep(&ts, NULL);
}

/* Imprime "[hh:mm:ss.mmm] <prefixo> mensagem" em uma única chamada, para
 * que as linhas de processos diferentes não se misturem no terminal. */
static void log_com_prefixo(const char *prefixo, const char *fmt, va_list ap)
{
    struct timespec ts;
    struct tm tm;
    char corpo[256];

    clock_gettime(CLOCK_REALTIME, &ts);
    localtime_r(&ts.tv_sec, &tm);
    vsnprintf(corpo, sizeof corpo, fmt, ap);
    printf("[%02d:%02d:%02d.%03ld] %s %s\n", tm.tm_hour, tm.tm_min,
           tm.tm_sec, ts.tv_nsec / 1000000, prefixo, corpo);
    fflush(stdout);
}

/* Log de um nó: "[hora] [nó 3] mensagem" */
static void log_no(const char *fmt, ...)
{
    char prefixo[32];
    va_list ap;
    snprintf(prefixo, sizeof prefixo, "[nó %d]", no.id);
    va_start(ap, fmt);
    log_com_prefixo(prefixo, fmt, ap);
    va_end(ap);
}

/* Log do launcher: "[hora] [launcher] mensagem" */
static void log_launcher(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    log_com_prefixo("[launcher]", fmt, ap);
    va_end(ap);
}

/* ========================================================================
 * REGIÃO 4: REDE (envio de mensagens UDP)
 * ======================================================================== */

/* Envia uma mensagem do tipo dado ao nó 'destino'. UDP não tem conexão:
 * se o destino estiver morto, o datagrama simplesmente se perde, e é
 * exatamente essa ausência de resposta que o algoritmo usa para detectar
 * falhas. */
static void enviar(int destino, tipo_msg_t tipo)
{
    struct sockaddr_in addr;
    mensagem_t m;

    m.tipo   = htonl((uint32_t)tipo);
    m.origem = htonl((uint32_t)no.id);

    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_port   = htons((uint16_t)(PORTA_BASE + destino));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    sendto(no.sock, &m, sizeof m, 0, (struct sockaddr *)&addr, sizeof addr);
}

/* Envia a mensagem a todos os nós, exceto eu mesmo */
static void enviar_a_todos(tipo_msg_t tipo)
{
    for (int j = 1; j <= no.n_nos; j++)
        if (j != no.id)
            enviar(j, tipo);
}

/* ========================================================================
 * REGIÃO 5: ALGORITMO BULLY (eleição)
 * ======================================================================== */

/* Conduz uma eleição Bully completa. É chamada SEMPRE pela thread monitor,
 * então não há duas eleições simultâneas no mesmo nó.
 *
 *   1. Envia ELECTION a todos os nós com ID maior que o meu.
 *   2. Espera um OK por ELECTION_TIMEOUT_MS.
 *   3. Sem OK  -> ninguém maior está vivo: eu venço e anuncio COORDINATOR.
 *   4. Com OK  -> um nó maior assumiu a eleição; espero o COORDINATOR dele.
 *                 Se ele não chegar a tempo, recomeço a eleição.
 */
static void executar_eleicao(void)
{
    for (;;) {
        /* Prepara o estado da eleição */
        pthread_mutex_lock(&no.mutex);
        no.em_eleicao    = 1;
        no.recebi_ok     = 0;
        no.pedir_eleicao = 0;
        no.lider         = 0;           /* não há líder conhecido agora */
        pthread_mutex_unlock(&no.mutex);

        log_no("*** iniciando ELEIÇÃO ***");

        /* Passo 1: ELECTION para todos com ID maior */
        for (int j = no.id + 1; j <= no.n_nos; j++) {
            log_no("ELECTION -> nó %d", j);
            enviar(j, MSG_ELECTION);
        }

        /* Passo 2: aguarda OK (ou o anúncio de um líder) */
        long long limite = agora_ms() + ELECTION_TIMEOUT_MS;
        while (agora_ms() < limite) {
            pthread_mutex_lock(&no.mutex);
            int parar = no.recebi_ok || no.lider != 0;
            pthread_mutex_unlock(&no.mutex);
            if (parar)
                break;
            dormir_ms(20);
        }

        pthread_mutex_lock(&no.mutex);
        int ok    = no.recebi_ok;
        int outro = no.lider != 0 && no.lider != no.id;
        if (outro) {
            /* Um líder já foi anunciado (COORDINATOR/HEARTBEAT) */
            no.em_eleicao = 0;
            pthread_mutex_unlock(&no.mutex);
            return;
        }
        if (!ok) {
            /* Passo 3: ninguém maior respondeu, eu sou o líder */
            no.lider      = no.id;
            no.em_eleicao = 0;
            pthread_mutex_unlock(&no.mutex);

            log_no("nenhum OK recebido: EU SOU O NOVO LÍDER");
            log_no("COORDINATOR -> todos");
            enviar_a_todos(MSG_COORDINATOR);
            return;
        }
        pthread_mutex_unlock(&no.mutex);

        /* Passo 4: recebi OK, aguardo o COORDINATOR do vencedor */
        log_no("recebi OK de um nó maior, aguardando COORDINATOR...");
        limite = agora_ms() + COORDINATOR_ESPERA_MS;
        while (agora_ms() < limite) {
            pthread_mutex_lock(&no.mutex);
            int lider = no.lider;
            if (lider != 0)
                no.em_eleicao = 0;
            pthread_mutex_unlock(&no.mutex);
            if (lider != 0)
                return;
            dormir_ms(20);
        }
        log_no("COORDINATOR não chegou a tempo, reiniciando eleição");
        /* volta ao início do for(;;) */
    }
}

/* ========================================================================
 * REGIÃO 6: THREADS DE HEARTBEAT E MONITORAMENTO
 * ======================================================================== */

/* Thread de heartbeat: enquanto eu for o líder, envia HEARTBEAT a todos
 * a cada HEARTBEAT_INTERVALO_MS. Seguidores não enviam nada. */
static void *thread_heartbeat(void *arg)
{
    (void)arg;
    for (;;) {
        pthread_mutex_lock(&no.mutex);
        int sou_lider = (no.lider == no.id);
        pthread_mutex_unlock(&no.mutex);

        if (sou_lider) {
            log_no("[HB] sou o líder, enviando HEARTBEAT a todos");
            enviar_a_todos(MSG_HEARTBEAT);
        }
        dormir_ms(HEARTBEAT_INTERVALO_MS);
    }
    return NULL;
}

/* Thread de monitoramento: decide quando uma eleição deve acontecer.
 * Motivos para disparar:
 *   - não conheço nenhum líder (início do sistema);
 *   - o líder está há mais de HEARTBEAT_TIMEOUT_MS sem enviar heartbeat;
 *   - o receptor pediu (recebi ELECTION de um nó menor, ou vi um líder
 *     "falso" de ID menor que o meu). */
static void *thread_monitor(void *arg)
{
    (void)arg;
    dormir_ms(ATRASO_INICIAL_MS);

    for (;;) {
        int disparar = 0;
        int lider_perdido = 0;

        pthread_mutex_lock(&no.mutex);
        if (no.pedir_eleicao) {
            disparar = 1;
        } else if (no.lider == 0) {
            disparar = 1;
        } else if (no.lider != no.id &&
                   agora_ms() - no.ultimo_hb > HEARTBEAT_TIMEOUT_MS) {
            disparar = 1;
            lider_perdido = no.lider;
        }
        pthread_mutex_unlock(&no.mutex);

        if (disparar) {
            if (lider_perdido)
                log_no("TIMEOUT: sem heartbeat do líder %d há mais de %d ms",
                       lider_perdido, HEARTBEAT_TIMEOUT_MS);
            executar_eleicao();
        }
        dormir_ms(MONITOR_INTERVALO_MS);
    }
    return NULL;
}

/* ========================================================================
 * REGIÃO 7: RECEPTOR (thread principal do nó)
 * ======================================================================== */

/* Trata uma mensagem recebida. Só altera o estado; quem conduz a eleição
 * é sempre a thread monitor (o receptor apenas "pede" via pedir_eleicao). */
static void tratar_mensagem(int tipo, int origem)
{
    switch (tipo) {

    case MSG_HEARTBEAT: {
        int novo_lider = 0, desafiar = 0;

        pthread_mutex_lock(&no.mutex);
        if (origem > no.id) {
            /* Heartbeat de um nó maior: aceito se não for de um líder
             * mais antigo/menor do que o que eu já conheço. */
            if (origem >= no.lider) {
                if (no.lider != origem)
                    novo_lider = 1;
                no.lider     = origem;
                no.ultimo_hb = agora_ms();
            }
        } else if (no.lider == no.id || no.lider == 0) {
            /* Alguém MENOR se acha líder, mas eu (maior) estou vivo:
             * desafio-o assumindo a liderança. */
            if (!no.em_eleicao) {
                no.pedir_eleicao = 1;
                desafiar = 1;
            }
        }
        pthread_mutex_unlock(&no.mutex);

        if (novo_lider)
            log_no("passo a seguir o líder %d", origem);
        else if (LOG_HEARTBEAT_RECEBIDO)
            log_no("HEARTBEAT <- nó %d", origem);
        if (desafiar)
            log_no("HEARTBEAT de nó menor (%d): vou assumir a liderança",
                   origem);
        break;
    }

    case MSG_ELECTION:
        /* Só recebo ELECTION de nós menores (Bully envia só para maiores).
         * Respondo OK ("deixa comigo") e passo a conduzir minha eleição. */
        log_no("ELECTION <- nó %d, respondendo OK", origem);
        enviar(origem, MSG_OK);
        pthread_mutex_lock(&no.mutex);
        if (!no.em_eleicao)
            no.pedir_eleicao = 1;
        pthread_mutex_unlock(&no.mutex);
        break;

    case MSG_OK:
        log_no("OK <- nó %d", origem);
        pthread_mutex_lock(&no.mutex);
        no.recebi_ok = 1;
        pthread_mutex_unlock(&no.mutex);
        break;

    case MSG_COORDINATOR:
        if (origem > no.id) {
            pthread_mutex_lock(&no.mutex);
            no.lider     = origem;
            no.ultimo_hb = agora_ms();
            pthread_mutex_unlock(&no.mutex);
            log_no("COORDINATOR <- nó %d: novo líder é o %d", origem, origem);
        } else {
            /* Um nó menor se anunciou líder, mas eu sou maior: contesto. */
            pthread_mutex_lock(&no.mutex);
            if (!no.em_eleicao)
                no.pedir_eleicao = 1;
            pthread_mutex_unlock(&no.mutex);
            log_no("COORDINATOR de nó menor (%d) ignorado: vou assumir",
                   origem);
        }
        break;

    default:
        break;
    }
}

/* Loop de recepção: bloqueia em recvfrom() e despacha cada datagrama */
static void loop_receptor(void)
{
    for (;;) {
        mensagem_t m;
        ssize_t n = recvfrom(no.sock, &m, sizeof m, 0, NULL, NULL);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            perror("recvfrom");
            return;
        }
        if (n != (ssize_t)sizeof m)
            continue;                       /* datagrama inválido */

        int tipo   = (int)ntohl(m.tipo);
        int origem = (int)ntohl(m.origem);
        if (origem < 1 || origem > no.n_nos || origem == no.id)
            continue;                       /* origem inválida */

        tratar_mensagem(tipo, origem);
    }
}

/* ========================================================================
 * REGIÃO 8: CORPO DE UM NÓ (executado em cada processo filho)
 * ======================================================================== */

static void executar_no(int id, int n_nos)
{
    pthread_t th_hb, th_mon;
    struct sockaddr_in addr;
    int opt = 1;

    /* Se o launcher morrer, este nó recebe SIGTERM (evita órfãos no WSL) */
    prctl(PR_SET_PDEATHSIG, SIGTERM);

    /* O pai trata SIGINT; no filho voltamos ao comportamento padrão */
    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);

    /* Inicializa o estado do nó */
    memset(&no, 0, sizeof no);
    no.id    = id;
    no.n_nos = n_nos;
    pthread_mutex_init(&no.mutex, NULL);
    no.lider     = 0;                 /* começa sem conhecer o líder */
    no.ultimo_hb = agora_ms();

    /* Cria e associa o socket UDP à porta deste nó */
    no.sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (no.sock < 0) {
        perror("socket");
        exit(1);
    }
    setsockopt(no.sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt);

    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_port   = htons((uint16_t)(PORTA_BASE + id));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (bind(no.sock, (struct sockaddr *)&addr, sizeof addr) < 0) {
        perror("bind");
        exit(1);
    }

    log_no("iniciado (pid %d, porta %d)", (int)getpid(), PORTA_BASE + id);

    /* Sobe as threads de heartbeat e monitoramento */
    pthread_create(&th_hb,  NULL, thread_heartbeat, NULL);
    pthread_create(&th_mon, NULL, thread_monitor,   NULL);
    pthread_detach(th_hb);
    pthread_detach(th_mon);

    /* A thread principal vira o receptor de mensagens */
    loop_receptor();
    exit(0);
}

/* ========================================================================
 * REGIÃO 9: LAUNCHER (processo pai, cria os nós e oferece o prompt)
 * ======================================================================== */

static pid_t pids[MAX_NOS + 1];            /* pids[id] = PID do nó (0 = morto)*/
static int   total_nos;
static volatile sig_atomic_t pedido_saida = 0;

static void tratar_sigint(int sig)
{
    (void)sig;
    pedido_saida = 1;
}

/* Cria o processo do nó 'id' com fork() */
static void iniciar_no(int id)
{
    fflush(stdout);                        /* evita duplicar buffer no filho */
    pid_t p = fork();
    if (p < 0) {
        perror("fork");
        return;
    }
    if (p == 0) {                          /* ----- processo filho ----- */
        executar_no(id, total_nos);
        _exit(0);
    }
    pids[id] = p;                          /* ----- processo pai ------ */
}

static void mostrar_status(void)
{
    printf("  ID   PID     ESTADO\n");
    for (int i = 1; i <= total_nos; i++) {
        if (pids[i])
            printf("  %-4d %-7d vivo\n", i, (int)pids[i]);
        else
            printf("  %-4d %-7s morto\n", i, "-");
    }
    fflush(stdout);
}

static void mostrar_ajuda(void)
{
    printf("Comandos:\n"
           "  kill <id>    mata o nó (SIGKILL), simulando queda\n"
           "  start <id>   recria o nó com fork()\n"
           "  status       lista os nós e seus PIDs\n"
           "  help         mostra esta ajuda\n"
           "  quit         encerra tudo e sai\n");
    fflush(stdout);
}

/* Detecta filhos que morreram por conta própria (não pelo comando kill) */
static void verificar_filhos_mortos(void)
{
    int status;
    pid_t p;
    while ((p = waitpid(-1, &status, WNOHANG)) > 0) {
        for (int i = 1; i <= total_nos; i++) {
            if (pids[i] == p) {
                pids[i] = 0;
                if (WIFSIGNALED(status))
                    log_launcher("nó %d (pid %d) morreu pelo sinal %d",
                                 i, (int)p, WTERMSIG(status));
                else
                    log_launcher("nó %d (pid %d) terminou (código %d)",
                                 i, (int)p, WEXITSTATUS(status));
            }
        }
    }
}

/* Encerra todos os nós vivos de forma limpa */
static void encerrar_todos(void)
{
    for (int i = 1; i <= total_nos; i++)
        if (pids[i])
            kill(pids[i], SIGTERM);
    for (int i = 1; i <= total_nos; i++) {
        if (pids[i]) {
            waitpid(pids[i], NULL, 0);
            pids[i] = 0;
        }
    }
}

/* Interpreta uma linha digitada. Retorna 1 se o usuário pediu para sair. */
static int processar_comando(char *linha)
{
    char *cmd = strtok(linha, " \t\r\n");
    char *arg = strtok(NULL, " \t\r\n");

    if (!cmd)
        return 0;

    if (strcmp(cmd, "quit") == 0 || strcmp(cmd, "exit") == 0) {
        return 1;

    } else if (strcmp(cmd, "status") == 0) {
        mostrar_status();

    } else if (strcmp(cmd, "help") == 0) {
        mostrar_ajuda();

    } else if (strcmp(cmd, "kill") == 0 || strcmp(cmd, "start") == 0) {
        int id = arg ? atoi(arg) : 0;
        if (id < 1 || id > total_nos) {
            printf("ID inválido (use 1..%d)\n", total_nos);
        } else if (cmd[0] == 'k') {
            if (!pids[id]) {
                printf("nó %d já está morto\n", id);
            } else {
                pid_t p = pids[id];
                kill(p, SIGKILL);          /* queda abrupta, sem aviso */
                waitpid(p, NULL, 0);
                pids[id] = 0;
                log_launcher("nó %d (pid %d) MORTO com SIGKILL", id, (int)p);
            }
        } else {
            if (pids[id]) {
                printf("nó %d já está vivo (pid %d)\n", id, (int)pids[id]);
            } else {
                log_launcher("recriando nó %d...", id);
                iniciar_no(id);
            }
        }

    } else {
        printf("comando desconhecido: %s (digite help)\n", cmd);
    }
    fflush(stdout);
    return 0;
}

int main(int argc, char **argv)
{
    total_nos = (argc > 1) ? atoi(argv[1]) : 5;
    if (total_nos < 2 || total_nos > MAX_NOS) {
        fprintf(stderr, "uso: %s [num_nos (2..%d)]\n", argv[0], MAX_NOS);
        return 1;
    }

    /* SIGINT sem SA_RESTART: interrompe o select() para podermos sair */
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = tratar_sigint;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);

    log_launcher("criando %d nós...", total_nos);
    for (int id = 1; id <= total_nos; id++)
        iniciar_no(id);

    dormir_ms(100);
    log_launcher("tabela ID -> PID:");
    mostrar_status();
    mostrar_ajuda();

    /* Loop do prompt: espera stdin por até 200 ms e, entre uma espera e
     * outra, verifica se algum filho morreu sozinho. */
    int sair = 0;
    printf("launcher> ");
    fflush(stdout);
    while (!sair && !pedido_saida) {
        fd_set rfds;
        struct timeval tv = { 0, 200000 };
        FD_ZERO(&rfds);
        FD_SET(STDIN_FILENO, &rfds);

        int r = select(STDIN_FILENO + 1, &rfds, NULL, NULL, &tv);
        verificar_filhos_mortos();

        if (r > 0) {
            char buf[256];
            ssize_t n = read(STDIN_FILENO, buf, sizeof buf - 1);
            if (n <= 0)
                break;                     /* EOF: encerra */
            buf[n] = '\0';

            /* Pode haver várias linhas coladas de uma vez */
            char *salvo;
            for (char *l = strtok_r(buf, "\n", &salvo); l && !sair;
                 l = strtok_r(NULL, "\n", &salvo))
                sair = processar_comando(l);

            if (!sair) {
                printf("launcher> ");
                fflush(stdout);
            }
        }
    }

    printf("\n");
    log_launcher("encerrando todos os nós...");
    encerrar_todos();
    log_launcher("fim.");
    return 0;
}
