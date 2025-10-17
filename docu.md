go setup
go build -o voice.exe ./cmd

gprc setup

protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/voice/voice.proto

//setup proto grpc for media
protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/media/media.proto


//setup proto for event
protoc --go_out=. --go_opt=paths=source_relative proto/voice/event/event.proto