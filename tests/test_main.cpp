#include <chrono>
#include <exception>
#include <iostream>

#include "test_framework.h"

std::vector<TestCase>& testRegistry() {
    static std::vector<TestCase> tests;
    return tests;
}

#include <cstring>

int main(int argc, char** argv) {
    int passed = 0, failed = 0;
    const char* filter = argc > 1 ? argv[1] : nullptr;  // run only tests whose name contains this
    for (const auto& t : testRegistry()) {
        if (filter && !std::strstr(t.name, filter)) continue;
        const auto start = std::chrono::steady_clock::now();
        try {
            t.fn();
            const auto ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
            std::cout << "[PASS] " << t.name << " (" << ms << " ms)\n";
            ++passed;
        } catch (const CheckFailure& f) {
            std::cout << "[FAIL] " << t.name << "\n       " << f.message << "\n";
            ++failed;
        } catch (const std::exception& e) {
            std::cout << "[FAIL] " << t.name << "\n       unexpected exception: " << e.what() << "\n";
            ++failed;
        }
    }
    std::cout << "\n" << passed << " passed, " << failed << " failed\n";
    return failed == 0 ? 0 : 1;
}
