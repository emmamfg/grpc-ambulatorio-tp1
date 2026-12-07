import sys
import grpc

import ambulatorio_pb2
import ambulatorio_pb2_grpc

try:
    from mytimer import tstamp_msg
except ImportError:
    import time
    def tstamp_msg(msg):
        print(f"[{time.strftime('%H:%M:%S')}] {msg}")


def main():
    if len(sys.argv) != 3:
        print("Uso: python3 fim_de_expediente.py <ender_ambulatorio> <porta_ambulatorio>")
        sys.exit(1)

    ender_ambulatorio = sys.argv[1]
    porta_ambulatorio = int(sys.argv[2])

    # Mensagem ao iniciar
    tstamp_msg("FE(%s,%d)" % (ender_ambulatorio, porta_ambulatorio))

    # Conecta-se ao servidor do ambulatório
    canal = grpc.insecure_channel(f'{ender_ambulatorio}:{porta_ambulatorio}')
    stub = ambulatorio_pb2_grpc.AmbulatorioStub(canal)

    # Executa o procedimento de término
    try:
        req = ambulatorio_pb2.TerminoRequest()
        resp = stub.Termino(req)
        valor_retorno = resp.liberados
    except Exception as e:
        valor_retorno = 0

    # Mensagem imediatamente ao retornar do procedimento término, antes de terminar
    tstamp_msg("FE -> %d" % (valor_retorno))


if __name__ == '__main__':
    main()