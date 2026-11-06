CC      = gcc
CFLAGS  = -Wall -Wextra -g -std=gnu11 -Isrc/common

COMMON_SRC = $(wildcard src/common/*.c)
COMMON_HDR = $(wildcard src/common/*.h)
SCHED_SRC  = $(wildcard src/scheduler/*.c)
WORKER_SRC = $(wildcard src/worker/*.c)
CLIENT_SRC = $(wildcard src/client/*.c)

JOB_SRC = $(wildcard tests/jobs/*.c)
JOB_BIN = $(patsubst tests/jobs/%.c,tests/bin/%,$(JOB_SRC))

all: scheduler worker client jobs

scheduler: $(SCHED_SRC) $(wildcard src/scheduler/*.h) $(COMMON_SRC) $(COMMON_HDR)
	$(CC) $(CFLAGS) -Isrc/scheduler -o $@ $(SCHED_SRC) $(COMMON_SRC)

worker: $(WORKER_SRC) $(wildcard src/worker/*.h) $(COMMON_SRC) $(COMMON_HDR)
	$(CC) $(CFLAGS) -Isrc/worker -o $@ $(WORKER_SRC) $(COMMON_SRC)

client: $(CLIENT_SRC) $(wildcard src/client/*.h) $(COMMON_SRC) $(COMMON_HDR)
	$(CC) $(CFLAGS) -Isrc/client -o $@ $(CLIENT_SRC) $(COMMON_SRC)

jobs: $(JOB_BIN)

tests/bin/%: tests/jobs/%.c
	@mkdir -p tests/bin
	$(CC) -O0 -g -o $@ $<

clean:
	rm -f scheduler worker client
	rm -rf tests/bin *.dSYM

.PHONY: all jobs clean
