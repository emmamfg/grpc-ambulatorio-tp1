import sys
import grpc

import ambulatorio_pb2
import ambulatorio_pb2_grpc
import consultorio_pb2
import consultorio_pb2_grpc

try:
    from mytimer import tstamp_msg
except ImportError:
    import time
    def tstamp_msg(msg):
        print(f"[{time.strftime('%H:%M:%S')}] {msg}")


def main():
    if len(sys.argv) != 5:
        print("Uso: python3 paciente.py <id_paciente> <problema> <ender_ambulatorio> <porta_ambulatorio>")
        sys.exit(1)

    id_paciente = float(sys.argv[1])
    problema = sys.argv[2]
    ender_ambulatorio = sys.argv[3]
    porta_ambulatorio = int(sys.argv[4])

    # Mensagem de início da execução do paciente
    tstamp_msg("PI(%4.1f,%s)" % (id_paciente, problema))

    # Conecta-se ao servidor do ambulatório
    canal_ambulatorio = grpc.insecure_channel(f'{ender_ambulatorio}:{porta_ambulatorio}')
    stub_ambulatorio = ambulatorio_pb2_grpc.AmbulatorioStub(canal_ambulatorio)

    # Executa o procedimento (procura por um médico)
    try:
        req = ambulatorio_pb2.ProcuraMedicoRequest(id_paciente=id_paciente)
        resp = stub_ambulatorio.ProcuraMedico(req)
        endereco_consultorio = resp.endereco
        porta_consultorio = resp.porta
        id_medico = resp.id_medico
    except Exception as e:
        endereco_consultorio = ""
        porta_consultorio = 0
        id_medico = 0.0

    # Mensagem imediatamente ao retornar de procura por um médico
    tstamp_msg("PPMR(%s:%d)" % (endereco_consultorio, porta_consultorio))

    # Se a porta retornada for igual a zero (sala de espera cheia ou término), o paciente termina
    if porta_consultorio == 0:
        sys.exit(0)

    # Conecta-se ao servidor de consultório do médico indicado
    canal_consultorio = grpc.insecure_channel(f'{endereco_consultorio}:{porta_consultorio}')
    stub_consultorio = consultorio_pb2_grpc.ConsultorioStub(canal_consultorio)

    # Executa o procedimento "consulta" no consultório do médico
    try:
        req_consulta = consultorio_pb2.ConsultaRequest(id_paciente=id_paciente, problema=problema)
        resp_consulta = stub_consultorio.Consulta(req_consulta)
        id_medico_retorno = resp_consulta.id_medico
    except Exception as e:
        id_medico_retorno = 0.0

    # Mensagem imediatamente ao retornar da consulta, antes de terminar
    tstamp_msg("PT -> %4.1f" % (id_medico_retorno))


if __name__ == '__main__':
    main()