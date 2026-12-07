PROTO_AMBULATORIO = ambulatorio.proto
PROTO_CONSULTORIO = consultorio.proto

stubs:
	python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. $(PROTO_AMBULATORIO)
	python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. $(PROTO_CONSULTORIO)

clean:
	rm -f *_pb2.py *_pb2_grpc.py

.PHONY: stubs clean