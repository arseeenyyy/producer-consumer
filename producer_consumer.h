#pragma once
#include <pthread.h>

struct shared_state {
  int value;       // cur value
  bool new_value;  // producer produced, consumer still haven't picked
  bool completed;  // producer ended all nums
  pthread_mutex_t mutex;
  pthread_cond_t produced;  // prod -> cons: new value
  pthread_cond_t consumed;  // cons -> prod: take value
};

struct producer_args {
  shared_state* state;
};

struct consumer_args {
  shared_state* state;
  int max_sleep_time;
  bool debug;
  int tid;
  int psum;
};

struct interruptor_args {
  shared_state* state;
  pthread_t* consumers;
  int n;
};

// the declaration of run threads can be changed as you like
int run_threads(int n, int max_sleep_time, bool debug);
