# Nathan Rose
CC      = g++
CFLAGS  = -g3 -Wall
TARGET1 = oss
TARGET2 = worker

OBJS1   = oss.o
OBJS2   = worker.o

all: $(TARGET1) $(TARGET2)

$(TARGET1): $(OBJS1)
	$(CC) $(CFLAGS) -o $(TARGET1) $(OBJS1)

$(TARGET2): $(OBJS2)
	$(CC) $(CFLAGS) -o $(TARGET2) $(OBJS2)

oss.o worker.o: resources.h

.SUFFIXES: .cpp .o

.cpp.o:
	$(CC) $(CFLAGS) -c $<

clean:
	/bin/rm -f *.o $(TARGET1) $(TARGET2) log.txt msgq.txt
