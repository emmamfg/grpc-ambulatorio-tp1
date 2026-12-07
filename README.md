# Simulação de Ambulatório com gRPC e Sincronização de Threads

Implementação em Python 3 de um sistema de pronto atendimento baseado em chamadas de procedimento remoto (**RPC**) com **gRPC** e sincronização multithread (`threading.Lock` e `threading.Condition`), desenvolvida para a disciplina de **Sistemas Computacionais e Distribuídos**.

## Arquitetura do Sistema

O sistema simula o pareamento em ordem de chegada (FIFO) entre médicos e pacientes em um ambulatório, com atendimento realizado no consultório de cada médico:

- **Servidor de Ambulatório (`ambulatorio.py` / `ambulatorio.proto`)**: gerencia a sala de espera, as filas FIFO de pacientes e médicos, o diretório de consultórios registrados, o contador de chamadas ativas e o encerramento ordenado via RPC.
- **Médico / Consultório (`medico.py` / `consultorio.proto`)**: inicia o servidor RPC do consultório, registra-se no ambulatório, chama pacientes, sincroniza as etapas de abertura da porta e duração da consulta e encerra ao fim do expediente.
- **Paciente (`paciente.py`)**: consulta o ambulatório para localizar um médico disponível (ou entra na fila/vai embora se a espera estiver lotada) e realiza o RPC de consulta no consultório indicado.
- **Fim de Expediente (`fim_de_expediente.py`)**: aciona o procedimento de término no ambulatório para liberar threads em espera e aguardar a conclusão das chamadas ativas antes do desligamento.

## Estrutura do Projeto

- `ambulatorio.proto` e `consultorio.proto`: definições dos serviços e mensagens gRPC.
- `ambulatorio.py`: implementação do servidor de ambulatório e controle de concorrência.
- `medico.py`: implementação do servidor de consultório e rotina de atendimento médico.
- `paciente.py`: cliente RPC referente ao paciente.
- `fim_de_expediente.py`: cliente RPC para encerrar o expediente do ambulatório.
- `Makefile`: automação da geração (`make stubs`) e limpeza (`make clean`) dos arquivos gerados pelo compilador gRPC.
- `mytimer.py`: módulo auxiliar fornecido pela disciplina para controle de tempo (`my_sleep`) e mensagens formatadas (`tstamp_msg`).

## Compilação dos Stubs e Execução

Certifique-se de ter `grpcio` e `grpcio-tools` instalados (ambiente de referência: Python 3.8+ e gRPC 1.70.0) e o arquivo `mytimer.py` na pasta do projeto.

### Gerar e limpar stubs

```bash
make stubs
make clean
