#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <doctest.h>
#include <producer_consumer.h>
#include <iostream>
#include <sstream>

void set_input(const std::string& input) {
  static std::stringstream ss;
  ss.clear();
  ss.str(input);
  std::cin.rdbuf(ss.rdbuf());
}

TEST_CASE("single consumer, no sleep") {
  set_input("1 2 3 4 5");
  int result = run_threads(1, 0, false);
  CHECK(result == 15);
}

TEST_CASE("multiple consumers, no sleep") {
  set_input("10 20 30 40 50");
  int result = run_threads(3, 0, false);
  CHECK(result == 150);
}

TEST_CASE("empty input") {
  set_input("");
  int result = run_threads(2, 0, false);
  CHECK(result == 0);
}

TEST_CASE("single value") {
  set_input("100");
  int result = run_threads(4, 0, false);
  CHECK(result == 100);
}

TEST_CASE("large number of values") {
  std::string input;
  int expected = 0;
  for (int i = 1; i <= 100; i++) {
    input += std::to_string(i) + " ";
    expected += i;
  }
  set_input(input);
  int result = run_threads(5, 0, false);
  CHECK(result == expected);
}

TEST_CASE("sleep test") {
  set_input("1 2 3 4 5");
  int result = run_threads(2, 100, false);
  CHECK(result == 15);
}

TEST_CASE("1 consumer with sleep") {
  set_input("1 2 3 4 5");
  int result = run_threads(1, 50, false);
  CHECK(result == 15);
}

TEST_CASE("debug doesn't affect") {
  set_input("1 2 3 4 5");
  int result_without_debug = run_threads(2, 0, false);

  set_input("1 2 3 4 5");
  int result_with_debug = run_threads(2, 0, true);

  CHECK(result_without_debug == result_with_debug);
}