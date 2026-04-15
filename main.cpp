#include <cstring>
#include <iostream>
#include "producer_consumer.h"

int main(int argc, char* argv[]) {
  if (argc < 3) {
    std::cerr << "usage: " << argv[0] << " <N>, <max_sleep_time> [--debug]\n";
    return 1;
  }
  int n = std::atoi(argv[1]);
  int max_sleep_time = std::atoi(argv[2]);
  bool debug = (argc > 3 && std::strcmp(argv[3], "--debug") == 0);
  std::cout << run_threads(n, max_sleep_time, debug) << std::endl;
  return 0;
}
