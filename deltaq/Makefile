CC = gcc
CFLAGS = -Wall -Wextra -Werror -pthread
TARGET = job-queue3
SRC = job-queue3.c test_deltaq.c
LDLIBS = -lrt

all: $(TARGET)

$(TARGET): $(SRC) deltaq.h
	$(CC) $(CFLAGS) $(SRC) -o $(TARGET) $(LDLIBS)

run: $(TARGET)
	./$(TARGET)

clean:
	rm -f $(TARGET)

.PHONY: all run clean
