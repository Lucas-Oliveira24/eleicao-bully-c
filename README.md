# eleicao-bully-c

Eleição automática de coordenador com o algoritmo **Bully** em C: processos criados com `fork()`, threads de heartbeat e monitoramento, e comunicação por mensagens **UDP**.

## Sumário

- [Sobre o projeto](#sobre-o-projeto)
- [Funcionalidades](#funcionalidades)
- [Pré-requisitos](#pré-requisitos)
- [Como compilar e executar](#como-compilar-e-executar)
- [Como usar](#como-usar)
- [Testes e exemplos de execução](#testes-e-exemplos-de-execução)
- [Como funciona](#como-funciona)
- [Estrutura do projeto](#estrutura-do-projeto)
- [Limitações e melhorias futuras](#limitações-e-melhorias-futuras)
- [Autores](#autores)

## Sobre o projeto

Trabalho da disciplina de **Sistemas Distribuídos**.

**Enunciado:** implementar um conjunto de processos distribuídos que realizem a eleição automática de um coordenador, usando o algoritmo Bully (ou Anel), com mensagens de *heartbeat* para detectar falhas e uma nova eleição quando o líder ficar indisponível.

**Demonstração pedida:** iniciar vários processos, identificar o líder, encerrar esse processo e mostrar a eleição de outro.

**Escolhas de projeto:**

| Decisão | Escolha |
|---|---|
| Algoritmo | Bully |
| Linguagem | C (arquivo único: `eleicao.c`) |
| Processos | `fork()` a partir de um launcher |
| Concorrência dentro do nó | 3 fluxos: receptor (thread principal), heartbeat e monitor (`pthread`) |
| Comunicação | Sockets UDP em `127.0.0.1`, porta `5000 + ID` |
| Ambiente | Linux (ou Windows via WSL2) |

## Funcionalidades

- Criação de N nós (2 a 16) como processos independentes, cada um com seu socket UDP.
- Eleição inicial automática: o nó de maior ID vivo vira coordenador.
- **Heartbeat:** o líder envia `HEARTBEAT` a cada 1 s; os seguidores monitoram o tempo desde o último recebido.
- **Detecção de falha:** 3 s sem heartbeat dispara uma nova eleição Bully.
- **Retorno de nó:** um nó recriado com ID maior retoma a liderança.
- **Prompt interativo** no launcher para derrubar e recriar nós (`kill`, `start`, `status`, `quit`).
- Logs com horário (ms) e ID do nó, que permitem acompanhar cada mensagem da eleição.

## Pré-requisitos

O programa usa chamadas exclusivas de Linux (`fork`, `prctl`, sockets POSIX). Por isso **não compila no Windows puro** (CMD, PowerShell ou MinGW): no Windows é preciso usar o **WSL2**. O macOS também não é suportado, porque `prctl` não existe lá.

### Linux (Debian/Ubuntu)

```bash
sudo apt update
sudo apt install build-essential git
```

Outras distribuições:

```bash
# Fedora
sudo dnf install gcc make git

# Arch Linux
sudo pacman -S base-devel git
```

Confira a instalação:

```bash
gcc --version
```

### Windows (via WSL2)

1. Abra o **PowerShell como administrador** e instale o WSL com o Ubuntu:

   ```powershell
   wsl --install -d Ubuntu-24.04
   ```

2. **Reinicie o computador** se o Windows pedir.
3. Abra o **Ubuntu** pelo menu Iniciar. Na primeira abertura ele pede para você criar um usuário e uma senha (a senha não aparece enquanto você digita).
4. Dentro do Ubuntu, instale o compilador e o git:

   ```bash
   sudo apt update
   sudo apt install build-essential git
   ```

5. Confirme que a instalação funcionou:

   ```bash
   gcc --version
   ```

> **Requisito do Windows:** a virtualização precisa estar habilitada (Gerenciador de Tarefas, aba Desempenho, CPU, "Virtualização: Habilitado"). Se o WSL travar ou não abrir, rode `wsl --update` e depois `wsl --shutdown` no PowerShell.

## Como compilar e executar

Os passos abaixo são **os mesmos no Linux e no terminal do WSL** (Ubuntu no Windows).

### 1. Obter o código

```bash
git clone https://github.com/Lucas-Oliveira24/eleicao-bully-c.git
cd eleicao-bully-c
```

> **No Windows/WSL:** clone dentro do sistema de arquivos do Linux (por exemplo em `~`) e não em `/mnt/c/...`. É mais rápido e evita problemas de permissão.

### 2. Compilar

```bash
gcc -Wall -Wextra -pthread -o eleicao eleicao.c
```

| Flag | Função |
|---|---|
| `-Wall -Wextra` | Liga os avisos do compilador (a compilação deve terminar **sem nenhum warning**) |
| `-pthread` | Habilita o suporte a threads POSIX |
| `-o eleicao` | Nome do executável gerado |

### 3. Executar

```bash
./eleicao 5
```

O argumento é o número de nós (2 a 16; se omitido, usa 5). Os nós recebem os IDs de 1 a N.

> **Portas usadas:** `5001` a `5000+N` em `127.0.0.1`. Se alguma estiver ocupada, o nó correspondente mostra um erro de `bind`; encerre o programa que a usa ou rode `pkill eleicao` e tente de novo.

## Como usar

Ao iniciar, o launcher cria os nós, mostra a tabela **ID → PID** e abre o prompt `launcher>`. Os logs dos nós aparecem no mesmo terminal; pode digitar o comando mesmo com o texto rolando, pois a linha só é lida ao apertar Enter.

| Comando | O que faz |
|---|---|
| `kill <id>` | Mata o nó com `SIGKILL`, simulando uma queda abrupta |
| `start <id>` | Recria o nó com `fork()` |
| `status` | Lista os nós e seus PIDs (vivo ou morto) |
| `help` | Mostra os comandos |
| `quit` | Encerra todos os nós e sai (`Ctrl+C` também encerra tudo) |

**Como ler o log:** cada linha tem o formato `[hh:mm:ss.mmm] [nó X] mensagem`.

| Trecho do log | Significado |
|---|---|
| `[HB] sou o líder, enviando HEARTBEAT` | O líder enviou o heartbeat da rodada (1 por segundo) |
| `TIMEOUT: sem heartbeat do líder X` | O nó detectou a falha do líder |
| `*** iniciando ELEIÇÃO ***` | O nó começou uma eleição Bully |
| `ELECTION -> nó Y` / `ELECTION <- nó Y` | Envio e recebimento da mensagem de eleição |
| `OK <- nó Y` | Um nó de ID maior respondeu |
| `EU SOU O NOVO LÍDER` | Nenhum nó maior respondeu; este nó venceu |
| `COORDINATOR <- nó Y` | O nó reconheceu Y como novo líder |

## Testes e exemplos de execução

Esta seção permite **reproduzir a demonstração** em qualquer máquina que cumpra os pré-requisitos. Os horários e PIDs mudam a cada execução, e linhas de nós diferentes podem aparecer em ordem ligeiramente distinta, pois os processos rodam em paralelo. O que deve se repetir são os **eventos e os resultados** descritos abaixo.

### Roteiro de demonstração (manual)

Execute `./eleicao 5` e siga os passos, esperando a eleição terminar (cerca de 4 s) entre um passo e outro:

| Passo | Ação | Resultado esperado |
|---|---|---|
| 1 | Iniciar `./eleicao 5` | Os nós 1 a 4 recebem OK dos maiores; o **nó 5** não recebe resposta e vira líder |
| 2 | `status` | 5 nós vivos |
| 3 | `kill 5` | Após ~3 s aparece `TIMEOUT: sem heartbeat do líder 5`; o **nó 4** vence e vira líder |
| 4 | `kill 4` | Novo `TIMEOUT`; o **nó 3** vira líder |
| 5 | `start 5` | O nó 5 sobe, inicia eleição, não recebe OK e **retoma a liderança** |
| 6 | `quit` | Todos os nós são encerrados |

### Execução automatizada (um comando)

Este comando executa exatamente o roteiro acima, sem digitar nada, e filtra as linhas de heartbeat para deixar o log mais limpo. Leva cerca de 30 s:

```bash
(sleep 6; echo status; sleep 1; echo kill 5; sleep 8; echo kill 4; sleep 8; echo start 5; sleep 6; echo quit) | ./eleicao 5 2>&1 | grep -v "\[HB\]"
```

### Saída de exemplo (trechos resumidos)

**1. Eleição inicial:** o nó 5 vence por ter o maior ID.

```text
[20:46:56.967] [launcher] criando 5 nós...
[20:46:56.967] [nó 1] iniciado (pid 120, porta 5001)
(...)
[20:46:57.468] [nó 1] *** iniciando ELEIÇÃO ***
[20:46:57.468] [nó 1] ELECTION -> nó 2
[20:46:57.468] [nó 2] ELECTION <- nó 1, respondendo OK
[20:46:57.468] [nó 1] OK <- nó 2
(...)
[20:46:58.480] [nó 5] nenhum OK recebido: EU SOU O NOVO LÍDER
[20:46:58.480] [nó 5] COORDINATOR -> todos
[20:46:58.480] [nó 1] COORDINATOR <- nó 5: novo líder é o 5
```

**2. Queda do líder (`kill 5`):** o timeout é detectado e o nó 4 assume.

```text
[20:47:03.973] [launcher] nó 5 (pid 129) MORTO com SIGKILL
[20:47:06.105] [nó 1] TIMEOUT: sem heartbeat do líder 5 há mais de 3000 ms
[20:47:06.105] [nó 4] *** iniciando ELEIÇÃO ***
[20:47:06.105] [nó 4] ELECTION -> nó 5
(...)
[20:47:07.114] [nó 4] nenhum OK recebido: EU SOU O NOVO LÍDER
[20:47:07.114] [nó 4] COORDINATOR -> todos
[20:47:07.114] [nó 1] COORDINATOR <- nó 4: novo líder é o 4
```

**3. Retorno do nó 5 (`start 5`):** retoma a liderança.

```text
[20:47:19.975] [launcher] recriando nó 5...
[20:47:19.976] [nó 5] iniciado (pid 139, porta 5005)
[20:47:20.476] [nó 5] *** iniciando ELEIÇÃO ***
[20:47:21.485] [nó 5] nenhum OK recebido: EU SOU O NOVO LÍDER
[20:47:21.485] [nó 5] COORDINATOR -> todos
[20:47:21.485] [nó 1] COORDINATOR <- nó 5: novo líder é o 5
```

Várias eleições simultâneas após a queda do líder são **esperadas**: todos os seguidores detectam o timeout quase ao mesmo tempo. O Bully resolve isso, pois quem recebe OK de um nó maior desiste, e só o maior ID vivo se declara líder.

### Verificar os processos e as threads (opcional)

Com o programa rodando, abra **outro terminal** (no Windows, outra janela do Ubuntu) e use:

```bash
pstree -p $(pgrep -o eleicao)     # árvore: launcher (pai) e nós (filhos)
ps -eLf | grep eleicao            # threads de cada nó (coluna LWP)
```

O `pstree` pode exigir `sudo apt install psmisc`. Cada nó deve aparecer com **3 threads** (principal, heartbeat e monitor), e os PIDs coincidem com os do comando `status`. Os processos não aparecem no Gerenciador de Tarefas do Windows porque rodam dentro da máquina virtual do WSL2.

### Experimentos extras

- **Menos nós:** `./eleicao 3` e derrube o líder (`kill 3`) para ver o nó 2 assumir.
- **Derrubar um nó que não é líder:** `kill 2` não causa eleição, pois o líder continua enviando heartbeat.
- **Voltar um nó menor:** `kill 1` e `start 1`; o nó 1 não toma a liderança. Ele passa a reconhecer o líder atual, seja por um heartbeat, seja por uma nova rodada de eleição que os nós maiores disparam ao receber o `ELECTION` dele (o líder continua o mesmo).
- **Alterar os tempos:** edite as constantes do topo do `eleicao.c` (veja a tabela abaixo) e recompile.

## Como funciona

### Arquitetura

```text
launcher (processo pai)
 ├── fork() → nó 1   [receptor | heartbeat | monitor]
 ├── fork() → nó 2   [receptor | heartbeat | monitor]
 ├── ...
 └── fork() → nó N   [receptor | heartbeat | monitor]

Comunicação: apenas mensagens UDP em 127.0.0.1, porta 5000 + ID
```

Cada nó é um processo com memória própria (sem variável compartilhada entre nós). Dentro dele há três fluxos:

| Fluxo | Função |
|---|---|
| **Principal (receptor)** | Fica bloqueado em `recvfrom()` e trata `HEARTBEAT`, `ELECTION`, `OK` e `COORDINATOR` |
| **Heartbeat** | A cada 1 s, se este nó é o líder, envia `HEARTBEAT` a todos |
| **Monitor** | A cada 200 ms verifica se o líder expirou (ou se há eleição a fazer) e conduz a eleição |

O estado do nó (líder atual, instante do último heartbeat, flags da eleição) é compartilhado pelas threads e protegido por um **mutex**.

### Mensagens

| Mensagem | Significado |
|---|---|
| `HEARTBEAT` | "Estou vivo", enviada periodicamente pelo líder |
| `ELECTION` | "Estou iniciando uma eleição", enviada aos nós de ID **maior** |
| `OK` | "Recebi, tenho ID maior, deixa comigo" |
| `COORDINATOR` | "Eu sou o novo líder", enviada a todos |

Cada mensagem é um datagrama de 8 bytes (tipo e ID de origem, em ordem de rede).

### Algoritmo Bully

Quando um nó detecta que o líder caiu:

1. Envia `ELECTION` a todos os nós com ID maior que o seu.
2. Espera um `OK` por 1 s.
3. **Sem OK:** nenhum nó maior está vivo, então ele se declara líder e envia `COORDINATOR` a todos.
4. **Com OK:** um nó maior assume a eleição; ele espera o `COORDINATOR` por até 3 s e, se não chegar, recomeça.

O maior ID vivo sempre vence. Se um nó de ID maior voltar, ele inicia uma eleição e retoma a liderança.

```mermaid
sequenceDiagram
    participant N3 as Nó 3
    participant N4 as Nó 4
    participant N5 as Nó 5 (líder)
    N5->>N3: HEARTBEAT
    N5->>N4: HEARTBEAT
    Note over N5: kill 5 (queda)
    Note over N3,N4: 3 s sem heartbeat: TIMEOUT
    N3->>N4: ELECTION
    N3->>N5: ELECTION (sem resposta)
    N4-->>N3: OK
    N4->>N5: ELECTION (sem resposta)
    Note over N4: nenhum OK: vence
    N4->>N3: COORDINATOR
    N4->>N3: HEARTBEAT (novo líder)
```

### Detecção de falhas (heartbeat)

O líder envia `HEARTBEAT` a cada 1 s. Cada seguidor guarda o instante do último recebido; se passarem mais de **3 s** (3x o intervalo, para tolerar atrasos sem falso positivo), o monitor declara o líder falho e inicia a eleição. O UDP não tem conexão, então a queda de um nó é percebida justamente pela ausência de mensagens.

Casos tratados para manter o sistema consistente:

- **Eleições simultâneas:** resolvidas pelo próprio Bully (quem recebe OK desiste).
- **Líder "falso" de ID menor:** se um nó recebe `HEARTBEAT` ou `COORDINATOR` de um nó menor enquanto está vivo, ele contesta e assume a liderança.
- **Nó maior que ainda não subiu:** se outro vira líder antes, o maior retoma a liderança ao entrar.
- **Processos órfãos:** os nós recebem `SIGTERM` se o launcher morrer (`prctl(PR_SET_PDEATHSIG)`), e o launcher trata o `Ctrl+C` encerrando todos.

### Parâmetros configuráveis

Ficam no início do `eleicao.c`; basta alterar e recompilar.

| Constante | Valor padrão | Descrição |
|---|---|---|
| `MAX_NOS` | 16 | Número máximo de nós |
| `PORTA_BASE` | 5000 | Nó de ID `i` escuta na porta `PORTA_BASE + i` |
| `HEARTBEAT_INTERVALO_MS` | 1000 | Intervalo entre heartbeats do líder |
| `HEARTBEAT_TIMEOUT_MS` | 3000 | Tempo sem heartbeat para declarar o líder falho |
| `MONITOR_INTERVALO_MS` | 200 | Frequência de checagem do monitor |
| `ELECTION_TIMEOUT_MS` | 1000 | Espera por um `OK` após enviar `ELECTION` |
| `COORDINATOR_ESPERA_MS` | 3000 | Espera pelo `COORDINATOR` após receber `OK` |
| `ATRASO_INICIAL_MS` | 500 | Atraso antes da primeira eleição, para todos os nós subirem |
| `LOG_HEARTBEAT_RECEBIDO` | 0 | `1` faz os seguidores logarem cada heartbeat recebido |

## Estrutura do projeto

```text
eleicao-bully-c/
├── eleicao.c     # Código-fonte completo (arquivo único, dividido em 9 regiões comentadas)
├── README.md     # Este arquivo
└── .gitignore    # Ignora binários e arquivos gerados (inclui o executável `eleicao`)
```

Regiões do `eleicao.c`:

| # | Região | Conteúdo |
|---|---|---|
| 1 | Constantes | Parâmetros de configuração |
| 2 | Tipos e estado | Mensagens e estado do nó |
| 3 | Utilitários | Tempo e log |
| 4 | Rede | Envio de mensagens UDP |
| 5 | Bully | Algoritmo de eleição |
| 6 | Threads | Heartbeat e monitoramento |
| 7 | Receptor | Tratamento das mensagens |
| 8 | Nó | Inicialização de um processo-nó |
| 9 | Launcher | `fork()` dos nós e prompt interativo |

## Limitações e melhorias futuras

- Todos os nós rodam na mesma máquina (`127.0.0.1`); para rodar em máquinas distintas seria preciso uma tabela de endereços IP.
- O UDP não garante entrega: não há retransmissão, e o sistema se apoia nos timeouts e nos heartbeats periódicos.
- Os IDs são fixos e conhecidos por todos, como exige o Bully; não há entrada dinâmica de novos nós além do intervalo 1..N.
- Funciona apenas em Linux/WSL2.
- Possíveis extensões: implementar também o algoritmo em **Anel** e comparar o número de mensagens, escalonar os timeouts por ID para reduzir eleições simultâneas e adicionar testes automatizados com verificação do líder esperado.

## Autores

**Nomes:**
- Gustavo Henrique Venâncio Meirelles de Souza
- Daniel Vilano Soares
- Lucas Gabriel de Carvalho Silva Oliveira
- Vitor Costa Andrade
- Rodrigo Lemes Zago
- Clara Magalhães dos Santos
  
**Disciplina:** Sistemas Distribuídos  
**Professor:** Diego Nunes Molinos  
**Instituição:** Universidade Federal de Uberlândia  
**Semestre:** 2026/02
