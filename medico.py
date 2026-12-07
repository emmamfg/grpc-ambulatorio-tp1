import sys
import threading
from concurrent import futures
import grpc

import consultorio_pb2
import consultorio_pb2_grpc
import ambulatorio_pb2
import ambulatorio_pb2_grpc

try:
    from mytimer import tstamp_msg, my_sleep
except ImportError:
    from mytimer import tstamp_msg, mysleep as my_sleep


class ConsultorioServicer(consultorio_pb2_grpc.ConsultorioServicer):
    def __init__(self):
        self.lock = threading.Lock()
        
        # Variáveis de condição para gerenciar o estado da porta e das consultas
        self.cond_porta_aberta = threading.Condition(self.lock)
        self.cond_consulta_terminada = threading.Condition(self.lock)
        self.cond_paciente_chegou = threading.Condition(self.lock)
        
        # Sincronização avançada para evitar condição de corrida entre consultas consecutivas
        self.cond_rpc_finalizada = threading.Condition(self.lock)
        self.rpc_finalizada = True
        
        # Estados compartilhados entre as threads do consultório
        self.porta_aberta = False
        self.id_paciente_atual = 0.0
        self.problema_atual = ""
        self.id_medico_resp = 0.0

    def Consulta(self, request, context):
        id_paciente = request.id_paciente
        problema = request.problema

        # Mensagem gerada imediatamente ao iniciar a RPC de consulta
        tstamp_msg("CI(%4.1f,%s)" % (id_paciente, problema))

        # Espera a thread principal do médico abrir a porta do consultório
        with self.lock:
            while not self.porta_aberta:
                self.cond_porta_aberta.wait()

            # Registra os dados do paciente atual e notifica que ele chegou
            self.id_paciente_atual = id_paciente
            self.problema_atual = problema
            self.cond_paciente_chegou.notify()

        # Aguarda a consulta terminar (enquanto a porta estiver aberta)
        with self.lock:
            while self.porta_aberta:
                self.cond_consulta_terminada.wait()
            
            id_medico = self.id_medico_resp
            tstamp_msg("CR(%4.1f,%4.1f)" % (id_paciente, id_medico))
            
            # Sinaliza que esta thread de RPC finalizou completamente seu ciclo
            self.rpc_finalizada = True
            self.cond_rpc_finalizada.notify()

            return consultorio_pb2.ConsultaResponse(id_medico=id_medico)


def executar_servidor_consultorio(servicer, porta_consultorio):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=5))
    consultorio_pb2_grpc.add_ConsultorioServicer_to_server(servicer, server)
    server.add_insecure_port(f'[::]:{porta_consultorio}')
    server.start()
    return server


def main():
    # Validação dos argumentos de linha de comando exigidos
    if len(sys.argv) != 6:
        print("Uso: python3 medico.py <porta_consultorio> <id_medico> <tempo_consulta> <ender_ambulatorio> <porta_ambulatorio>")
        sys.exit(1)

    porta_consultorio = int(sys.argv[1])
    id_medico = float(sys.argv[2])
    tempo_consulta = float(sys.argv[3])
    ender_ambulatorio = sys.argv[4]
    porta_ambulatorio = int(sys.argv[5])

    # Instancia o servicer do consultório e inicia o servidor gRPC local
    consultorio_servicer = ConsultorioServicer()
    consultorio_servicer.id_medico_resp = id_medico
    server_consultorio = executar_servidor_consultorio(consultorio_servicer, porta_consultorio)

    # Configura o canal gRPC de comunicação com o servidor de ambulatório central
    canal_ambulatorio = grpc.insecure_channel(f'{ender_ambulatorio}:{porta_ambulatorio}')
    stub_ambulatorio = ambulatorio_pb2_grpc.AmbulatorioStub(canal_ambulatorio)

    # Tenta realizar o registro do médico no ambulatório
    try:
        req_reg = ambulatorio_pb2.RegistraMedicoRequest(id_medico=id_medico, porta=porta_consultorio)
        resp_reg = stub_ambulatorio.RegistraMedico(req_reg)
        retorno_registro = resp_reg.status
    except Exception as e:
        retorno_registro = -1

    # Mensagem de início da execução do médico
    tstamp_msg("MI(%4.1f) x %3.1f @ %d = %d" % (id_medico, tempo_consulta, porta_consultorio, retorno_registro))

    # Se o registro falhar (retorno -1), encerra o médico imediatamente
    if retorno_registro == -1:
        server_consultorio.stop(0)
        sys.exit(0)

    try:
        # Laço principal de atendimento diário do médico
        while True:
            tstamp_msg("MCPI")
            
            # Solicita um paciente ao ambulatório via RPC
            req_chamada = ambulatorio_pb2.ChamaPacienteRequest(id_medico=id_medico)
            resp_chamada = stub_ambulatorio.ChamaPaciente(req_chamada)
            id_paciente = resp_chamada.id_paciente

            tstamp_msg("MCPR -> %4.1f" % (id_paciente))

            # Se o ID retornado for menor que 1.0, indica término do expediente
            if id_paciente < 1.0:
                tstamp_msg("MT")
                break

            # Garante que a RPC anterior encerrou totalmente antes de abrir a porta para a nova consulta
            with consultorio_servicer.lock:
                while not consultorio_servicer.rpc_finalizada:
                    consultorio_servicer.cond_rpc_finalizada.wait()

                consultorio_servicer.rpc_finalizada = False
                consultorio_servicer.porta_aberta = True
                consultorio_servicer.cond_porta_aberta.notify()

            # Aguarda a chegada do paciente e os dados da consulta de forma sincronizada (sem espera ativa)
            with consultorio_servicer.lock:
                while consultorio_servicer.id_paciente_atual == 0.0:
                    consultorio_servicer.cond_paciente_chegou.wait()
                
                tstamp_msg("MAI(%4.1f,%s)" % (consultorio_servicer.id_paciente_atual, consultorio_servicer.problema_atual))

            # Executa a simulação do tempo de atendimento da consulta médica
            my_sleep(tempo_consulta)

            # Fecha a porta do consultório e finaliza o atendimento atual
            with consultorio_servicer.lock:
                consultorio_servicer.porta_aberta = False
                consultorio_servicer.id_paciente_atual = 0.0
                consultorio_servicer.problema_atual = ""
                consultorio_servicer.cond_consulta_terminada.notify_all()

            tstamp_msg("MAF")
            # Nota: O my_sleep(0.1) entre consultas é executado no ChamaPaciente (no ambulatorio.py) conforme o enunciado.

    except KeyboardInterrupt:
        pass
    finally:
        # Garante o encerramento limpo do servidor gRPC local ao sair
        server_consultorio.stop(0)


if __name__ == '__main__':
    main()