import sys
import threading
from concurrent import futures
import grpc
import urllib.parse

import ambulatorio_pb2
import ambulatorio_pb2_grpc

try:
    from mytimer import tstamp_msg, my_sleep
except ImportError:
    from mytimer import tstamp_msg, mysleep as my_sleep

def split_peer(addr_str: str):
    addr_str = urllib.parse.unquote(addr_str)
    if addr_str.startswith(("ipv4:", "ipv6:")):
        addr_str = addr_str.split(":", 1)[1]
    address, separator, port = addr_str.rpartition(":")
    if address.startswith("[") and address.endswith("]"):
        address = address[1:-1]
    if address in ["::1", "0:0:0:0:0:0:0:1"]:
        address = "localhost"
    return address, int(port)

class Prontuario:
    def __init__(self, lock, id_paciente=0.0, id_medico=0.0):
        self.id_paciente = id_paciente
        self.id_medico = id_medico
        self.cond = threading.Condition(lock)
        self.endereco_consultorio = ""
        self.porta_consultorio = 0

class AmbulatorioServicer(ambulatorio_pb2_grpc.AmbulatorioServicer):
    def __init__(self, num_cadeiras, num_medicos, stop_event):
        self.num_cadeiras = num_cadeiras
        self.max_medicos = num_medicos
        self.stop_event = stop_event
        
        # Mutex global para proteger todas as estruturas de dados compartilhadas
        self.lock = threading.Lock()
        
        # Filas FIFO e diretórios de controle
        self.fila_pacientes = []
        self.fila_medicos = []
        self.diretorio_medicos = {}
        
        # Controle de concorrência para o término seguro do servidor
        self.chamadas_ativas = 0
        self.cond_termino = threading.Condition(self.lock)
        self.terminando = False

    def _increment_active(self):
        with self.lock:
            self.chamadas_ativas += 1

    def _decrement_active(self):
        with self.lock:
            self.chamadas_ativas -= 1
            if self.terminando and self.chamadas_ativas == 0:
                self.cond_termino.notify_all()

    def RegistraMedico(self, request, context):
        self._increment_active()
        try:
            # Obtém o endereço real da máquina do médico através do contexto gRPC
            peer_str = context.peer()
            endereco, porta_transporte = split_peer(peer_str)
            
            id_medico = request.id_medico
            porta_consultorio = request.porta

            with self.lock:
                # Rejeita se o expediente já terminou, se atingiu o limite ou se o ID já existe
                if self.terminando or len(self.diretorio_medicos) >= self.max_medicos or id_medico in self.diretorio_medicos:
                    retorno = -1
                else:
                    self.diretorio_medicos[id_medico] = {
                        'endereco': endereco,
                        'porta': porta_consultorio
                    }
                    retorno = 0
            
            tstamp_msg("ARM(%4.1f) @ %s:%d = %d" % (id_medico, endereco, porta_consultorio, retorno))
            return ambulatorio_pb2.RegistraMedicoResponse(status=retorno)
        finally:
            self._decrement_active()

    def ProcuraMedico(self, request, context):
        self._increment_active()
        try:
            id_paciente = request.id_paciente
            tstamp_msg("APMI(%4.1f)" % (id_paciente))

            prontuario = None
            endereco, porta, id_medico = "", 0, 0.0

            with self.lock:
                if self.terminando:
                    pass  # Deixa o fluxo passar para garantir a emissão da mensagem APMR
                elif len(self.fila_medicos) > 0:
                    # Caso já haja um médico esperando na fila, pareia imediatamente
                    prontuario = self.fila_medicos.pop(0)
                    prontuario.id_paciente = id_paciente
                    id_medico = prontuario.id_medico
                    
                    info_medico = self.diretorio_medicos.get(id_medico)
                    if info_medico:
                        endereco = info_medico['endereco']
                        porta = info_medico['porta']
                        prontuario.endereco_consultorio = endereco
                        prontuario.porta_consultorio = porta

                    prontuario.cond.notify()
                
                elif len(self.fila_pacientes) < self.num_cadeiras:
                    # Caso contrário e havendo cadeiras, o paciente entra na fila de espera
                    prontuario = Prontuario(self.lock, id_paciente=id_paciente)
                    self.fila_pacientes.append(prontuario)
                    
                    tstamp_msg("APME(%4.1f)" % (id_paciente))
                    
                    # Aguarda notificação de um médico utilizando while (proteção contra wake-ups espúrios)
                    while prontuario.id_medico == 0.0 and not self.terminando:
                        prontuario.cond.wait()
                    
                    id_medico = prontuario.id_medico
                    endereco = prontuario.endereco_consultorio
                    porta = prontuario.porta_consultorio
                else:
                    pass  # Sala de espera cheia: retorna valores zerados

            # Mensagem gerada imediatamente antes de retornar ao cliente
            tstamp_msg("APMR(%4.1f) -> M(%4.1f) @ %s:%d" % (id_paciente, id_medico, endereco, porta))
            return ambulatorio_pb2.ProcuraMedicoResponse(endereco=endereco, porta=porta, id_medico=id_medico)
        finally:
            self._decrement_active()

    def ChamaPaciente(self, request, context):
        self._increment_active()
        try:
            id_medico = request.id_medico
            tstamp_msg("ACPI(%4.1f)" % (id_medico))

            id_paciente = 0.0

            with self.lock:
                if self.terminando:
                    id_paciente = 0.0
                elif len(self.fila_pacientes) > 0:
                    # Se houver pacientes na fila, remove o primeiro e pareia
                    prontuario = self.fila_pacientes.pop(0)
                    prontuario.id_medico = id_medico
                    
                    info_medico = self.diretorio_medicos.get(id_medico)
                    if info_medico:
                        prontuario.endereco_consultorio = info_medico['endereco']
                        prontuario.porta_consultorio = info_medico['porta']
                    
                    id_paciente = prontuario.id_paciente
                    prontuario.cond.notify()
                else:
                    # Se não houver pacientes, o médico cria um prontuário e aguarda
                    prontuario = Prontuario(self.lock, id_medico=id_medico)
                    self.fila_medicos.append(prontuario)
                    
                    tstamp_msg("ACPE(%4.1f)" % (id_medico))
                    
                    # Aguarda a chegada de um paciente de forma segura
                    while prontuario.id_paciente == 0.0 and not self.terminando:
                        prontuario.cond.wait()
                    
                    id_paciente = prontuario.id_paciente

            # Executa a espera temporal de 0,1s exigida antes de retornar (exceto no término)
            if id_paciente >= 1.0:
                my_sleep(0.1)

            # Mensagem gerada imediatamente antes de retornar ao médico
            tstamp_msg("ACPR(%4.1f) -> P(%4.1f)" % (id_medico, id_paciente))
            return ambulatorio_pb2.ChamaPacienteResponse(id_paciente=id_paciente)
        finally:
            self._decrement_active()

    def Termino(self, request, context):
        tstamp_msg("ATEI")
        with self.lock:
            self.terminando = True
            
            # Notifica e libera médicos que estavam esperando
            liberados = 0
            for prontuario in self.fila_medicos:
                prontuario.id_paciente = 0.0
                prontuario.cond.notify()
                liberados += 1
            self.fila_medicos.clear()

            # Notifica e libera pacientes que estavam esperando (contagem negativa conforme enunciado)
            pacientes_liberados = 0
            for prontuario in self.fila_pacientes:
                prontuario.id_medico = 0.0
                prontuario.cond.notify()
                pacientes_liberados += 1
            self.fila_pacientes.clear()

            if pacientes_liberados > 0:
                liberados = -pacientes_liberados

            # Aguarda estritamente todas as chamadas RPC em andamento finalizarem
            while self.chamadas_ativas > 0:
                self.cond_termino.wait()

        tstamp_msg("ATER -> %d" % (liberados))
        
        # Sinaliza para a thread de monitoramento fechar o servidor com segurança
        self.stop_event.set()
        return ambulatorio_pb2.TerminoResponse(liberados=liberados)


def serve():
    if len(sys.argv) != 4:
        print("Uso: python3 ambulatorio.py <num_cadeiras> <num_medicos> <porta>")
        sys.exit(1)

    num_cadeiras = int(sys.argv[1])
    num_medicos = int(sys.argv[2])
    porta = int(sys.argv[3])

    tstamp_msg("AI(%d,%d)@%d" % (num_cadeiras, num_medicos, porta))

    stop_event = threading.Event()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=50))
    servicer = AmbulatorioServicer(num_cadeiras, num_medicos, stop_event)
    ambulatorio_pb2_grpc.add_AmbulatorioServicer_to_server(servicer, server)

    server.add_insecure_port(f'[::]:{porta}')
    server.start()

    # Thread daemon responsável por aguardar o término e desligar o servidor gRPC
    def shutdown_watcher():
        stop_event.wait()
        my_sleep(1.0)  # Garante tempo para a resposta do Termino ser enviada ao cliente
        server.stop(0)

    threading.Thread(target=shutdown_watcher, daemon=True).start()
    server.wait_for_termination()


if __name__ == '__main__':
    serve()