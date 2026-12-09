CC      = gcc
CFLAGS  = -Wall -Wextra -g -std=gnu11 -pthread -Iinclude
LDFLAGS = -pthread

HEADERS    = $(wildcard include/*.h)
COMMON_SRC = $(wildcard src/common/*.c)
SCHED_SRC  = $(wildcard src/scheduler/*.c)
WORKER_SRC = $(wildcard src/worker/*.c)
CLIENT_SRC = $(wildcard src/client/*.c)

all: scheduler worker client

scheduler: $(SCHED_SRC) $(COMMON_SRC) $(HEADERS)
	$(CC) $(CFLAGS) -o $@ $(SCHED_SRC) $(COMMON_SRC) $(LDFLAGS)

worker: $(WORKER_SRC) $(COMMON_SRC) $(HEADERS)
	$(CC) $(CFLAGS) -o $@ $(WORKER_SRC) $(COMMON_SRC) $(LDFLAGS)

client: $(CLIENT_SRC) $(COMMON_SRC) $(HEADERS)
	$(CC) $(CFLAGS) -o $@ $(CLIENT_SRC) $(COMMON_SRC) $(LDFLAGS)

clean:
	rm -f scheduler worker client
	rm -rf *.dSYM

.PHONY: all clean
