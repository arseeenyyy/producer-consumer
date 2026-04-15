#include "producer_consumer.h"
#include <unistd.h>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

int get_tid(int id = 0) {
  static thread_local std::shared_ptr<int> tid = std::make_shared<int>(0);
  if (id > 0) {
    *tid = id;
  }
  return *tid;
}

void* producer_routine(void* arg) {
  // read data, loop through each value and update the value, notify consumer,
  // wait for consumer to process
  get_tid(2);
  auto* args = static_cast<producer_args*>(arg);
  shared_state* s = args->state;
  std::string line;
  std::getline(std::cin, line);
  std::istringstream iss(line);

  int n;
  while (iss >> n) {
    pthread_mutex_lock(&s->mutex);
    s->value = n;
    s->new_value = true;
    pthread_cond_signal(&s->produced);

    while (s->new_value) {
      pthread_cond_wait(&s->consumed, &s->mutex);
    }

    pthread_mutex_unlock(&s->mutex);
  }
  pthread_mutex_lock(&s->mutex);
  s->completed = true;
  pthread_cond_broadcast(&s->produced);
  pthread_mutex_unlock(&s->mutex);
  return nullptr;
}

void* consumer_routine(void* arg) {
  // for every update issued by producer, read the value and add to sum
  // return pointer to result (for particular consumer)
  pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, nullptr);
  auto* args = static_cast<consumer_args*>(arg);
  get_tid(args->tid);
  shared_state* s = args->state;

  int* result = new int(0);

  while (true) {
    pthread_mutex_lock(&s->mutex);

    while (!s->new_value && !s->completed) {
      pthread_cond_wait(&s->produced, &s->mutex);
    }
    if (!s->new_value && s->completed) {
      pthread_mutex_unlock(&s->mutex);
      break;
    }
    int val = s->value;
    s->new_value = false;
    pthread_cond_signal(&s->consumed);
    pthread_mutex_unlock(&s->mutex);

    args->psum += val;
    *result = args->psum;

    if (args->debug) {
      std::cout << "(" << get_tid() << ", " << args->psum << ")" << std::endl;
    }

    if (args->max_sleep_time > 0) {
      usleep((rand() % args->max_sleep_time) * 1000);
    }
  }

  return static_cast<void*>(result);
}

void* consumer_interruptor_routine(void* arg) {
  // SharedState* state = static_cast<SharedState*>(arg);
  // interrupt random consumer while producer is running
  get_tid(3);
  auto* args = static_cast<interruptor_args*>(arg);
  shared_state* s = args->state;

  while (true) {
    pthread_mutex_lock(&s->mutex);
    bool done = s->completed;
    pthread_mutex_unlock(&s->mutex);
    if (done) break;

    int idx = rand() % args->n;
    pthread_cancel(args->consumers[idx]);
  }
  return nullptr;
}

// the declaration of run threads can be changed as you like
int run_threads(int n, int max_sleep_time, bool debug) {
  get_tid(1);
  // start N threads and wait until they're done
  // return aggregated sum of values
  shared_state state;
  state.value = 0;
  state.new_value = false;
  state.completed = false;
  pthread_mutex_init(&state.mutex, nullptr);
  pthread_cond_init(&state.produced, nullptr);
  pthread_cond_init(&state.consumed, nullptr);

  producer_args p_args;
  p_args.state = &state;

  pthread_t producer;
  pthread_create(&producer, nullptr, producer_routine, &p_args);

  pthread_t* consumers = new pthread_t[n];
  consumer_args* c_args = new consumer_args[n];
  for (int i = 0; i < n; i++) {
    c_args[i].state = &state;
    c_args[i].max_sleep_time = max_sleep_time;
    c_args[i].debug = debug;
    c_args[i].tid = 4 + i;
    c_args[i].psum = 0;

    pthread_create(&consumers[i], nullptr, consumer_routine, &c_args[i]);
  }

  interruptor_args i_args;
  i_args.state = &state;
  i_args.consumers = consumers;
  i_args.n = n;

  pthread_t interruptor;
  pthread_create(&interruptor, nullptr, consumer_interruptor_routine, &i_args);

  pthread_join(producer, nullptr);
  pthread_join(interruptor, nullptr);

  int total = 0;
  for (int i = 0; i < n; i++) {
    void* retval;
    pthread_join(consumers[i], &retval);

    int* consumer_sum = static_cast<int*>(retval);
    total += *consumer_sum;
    delete consumer_sum;
  }

  delete[] consumers;
  delete[] c_args;
  pthread_mutex_destroy(&state.mutex);
  pthread_cond_destroy(&state.produced);
  pthread_cond_destroy(&state.consumed);

  return total;
}