BINARY_DIR := bin
LOCAL_CMDS := genconfig
SERVER_CMDS := heraclius demo injectfaults benchmark
MODULE := github.com/zhuangy47/heraclius

.PHONY: all clean linux test fmt $(LOCAL_CMDS) $(SERVER_CMDS)

all: $(LOCAL_CMDS) $(SERVER_CMDS)

$(LOCAL_CMDS):
	go build -o $(BINARY_DIR)/$@ ./cmd/$@

$(SERVER_CMDS):
	GOOS=linux GOARCH=amd64 go build -o $(BINARY_DIR)/$@ ./cmd/$@

test:
	go test ./...

clean:
	rm -rf $(BINARY_DIR)

fmt:
	go fmt ./...