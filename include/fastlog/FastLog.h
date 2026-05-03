#pragma once
#include <cstdio>
#define DEBUG_D(fmt, ...) ((void)0)
#define DEBUG_I(fmt, ...) ((void)0)
#define DEBUG_W(fmt, ...) std::fprintf(stderr, "[W] " fmt "\n", ##__VA_ARGS__)
#define DEBUG_E(fmt, ...) std::fprintf(stderr, "[E] " fmt "\n", ##__VA_ARGS__)
#define DEBUG_F(fmt, ...) std::fprintf(stderr, "[F] " fmt "\n", ##__VA_ARGS__)
