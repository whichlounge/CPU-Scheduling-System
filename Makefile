CC = gcc
CFLAGS = -Wall -Wextra -std=c11 -pthread
LDFLAGS = -pthread -lrt

SRC_DIR = src

.PHONY: all clean

all: scheduler report

scheduler: $(SRC_DIR)/scheduler.c $(SRC_DIR)/logger.c $(SRC_DIR)/shared_report.h
	$(CC) $(CFLAGS) -o scheduler $(SRC_DIR)/scheduler.c $(SRC_DIR)/logger.c $(LDFLAGS)

report: $(SRC_DIR)/report.c $(SRC_DIR)/shared_report.h
	$(CC) $(CFLAGS) -o report $(SRC_DIR)/report.c $(LDFLAGS)

clean:
	rm -f scheduler report schedule.log results.txt
