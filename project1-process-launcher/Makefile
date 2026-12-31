# Nathan Rose
CXX = g++
CXXFLAGS = -g3 -Wall

TARGET1 = oss
TARGET2 = user

all: oss user

oss: oss.o
	$(CXX) -o $(TARGET1) oss.o

user: user.o
	$(CXX) -o $(TARGET2) user.o

oss.o: oss.cpp
	$(CXX) $(CXXFLAGS) -c oss.cpp

user.o: user.cpp
	$(CXX) $(CXXFLAGS) -c user.cpp

clean: 
	/bin/rm -f *.o oss user