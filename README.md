# MPComm — Conta bancária replicada por multicast totalmente ordenado

Este projeto demonstra multicast totalmente ordenado em uma conta bancária replicada. Vários processos mantêm réplicas independentes e aplicam as mesmas transações na mesma ordem global, determinada por relógios vetoriais e uma barreira por rodada.

## Integrantes

| Nome | Matrícula | E-mail |
|---|---|---|
| Carlos André Scherer | 202301429 | carlos.scherer@discente.ufg.br |
| Maria Michelle Rodrigues Amaral | 202401809 | mariaamaral@discente.com |

## Aplicação bancária

Todas as réplicas começam com o saldo definido por `BANK_INITIAL_BALANCE`, atualmente zero. Cada transação vale `TRANSACTION_AMOUNT`, atualmente 100 unidades:

- Processos com ID par enviam depósitos, que sempre são aceitos.
- Processos com ID ímpar enviam saques, aceitos somente quando há saldo suficiente.
- Um saque recusado não altera o saldo.

Cada processo aplica as transações na ordem em que as entrega. Por exemplo, se um saque chegar antes de um depósito, ele pode ser recusado; se chegar depois, pode ser aceito. Assim, receber o mesmo conjunto de mensagens não implica obter o mesmo saldo ou o mesmo histórico de saques.

O servidor de comparação apresenta, para cada réplica, o saldo e as quantidades de saques aceitos e recusados. Também compara as identidades das mensagens em cada posição da ordem de entrega e informa se os estados bancários convergiram.

## Componentes e comunicação

- **`peerCommunicatorUDP.py`** executa em cada peer. Envia e recebe mensagens UDP, aplica as transações bancárias e reporta o resultado ao servidor de comparação.
- **`GroupMngr.py`** mantém a lista de peers registrados e fornece seus endereços.
- **`comparisonServer.py`** inicia o experimento, recebe os registros dos peers e compara as ordens e os estados das réplicas.
- **`replicatedBank.py`** define como gerar e aplicar as transações da aplicação.
- **`constMP.py`** concentra endereços, portas, quantidade de peers e parâmetros da conta.

## Coordenação

Cada transmissão recebe um relógio vetorial: ao enviar, o peer incrementa sua própria coordenada; ao receber, o peer incorpora o timestamp recebido ao seu conhecimento local.

As mensagens são organizadas em rodadas pelo número de sequência de cada emissor. Uma rodada só é entregue depois que todos os peers tiverem recebido a mensagem correspondente de todos os emissores. Os candidatos da rodada são ordenados pelo relógio vetorial e, para timestamps concorrentes, por uma chave determinística baseada na soma das coordenadas, no vetor completo e no ID do emissor. Como todos os receptores executam exatamente essa ordenação sobre o mesmo conjunto, a entrega é totalmente ordenada e todas as réplicas produzem o mesmo estado.


## Configuração e execução

É necessário usar Python e instalar a dependência `requests` nos computadores que executam os peers. Cada peer consulta um serviço externo para descobrir seu IP público.

1. Em `constMP.py`, configure `SERVER_ADDR` e `GROUPMNGR_ADDR` com o endereço público da máquina dos servidores. Ajuste `N` para a quantidade de peers que participarão do experimento; todos os processos devem usar o mesmo valor.
2. Na máquina dos servidores, inicie *GroupMngr.py*
3. Em cada máquina peer, inicie *peerCommunicatorUDP.py*
4. Quando todos os peers estiverem registrados, inicie na máquina dos servidores *comparisonServer.py*

5. Informe quantas mensagens cada peer deve enviar. Ao final, consulte a saída do servidor de comparação e os arquivos `logfile<ID>.log`, criados nos computadores dos peers.
