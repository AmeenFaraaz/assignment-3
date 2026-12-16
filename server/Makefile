ifeq ($(origin CC),default)
CC = $(CROSS_COMPILE)gcc
endif
CFLAGS ?= -g -Wall -Wextra -Werror
override CFLAGS += -pthread
override LDFLAGS += -pthread

all: aesdsocket
default: all

aesdsocket: aesdsocket.c
	$(CC) $(CFLAGS) $< -o $@ $(LDFLAGS)

clean:
	rm -f aesdsocket *.o

.PHONY: all default clean
