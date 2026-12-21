#pragma once
// Minimal "--name value" / "--name=value" / "--flag" argument parser for the CLI tools.

#include <cstdlib>
#include <iostream>
#include <map>
#include <set>
#include <string>

struct Args {
    std::map<std::string, std::string> values;
    std::set<std::string> flags;

    Args(int argc, char** argv) {
        for (int i = 1; i < argc; ++i) {
            std::string a = argv[i];
            if (a.rfind("--", 0) != 0) continue;
            a = a.substr(2);
            const auto eq = a.find('=');
            if (eq != std::string::npos) {
                values[a.substr(0, eq)] = a.substr(eq + 1);
            } else if (i + 1 < argc && std::string(argv[i + 1]).rfind("--", 0) != 0) {
                values[a] = argv[++i];  // allows negative numbers such as "--partition -1"
            } else {
                flags.insert(a);
            }
        }
    }

    bool has(const std::string& k) const { return values.count(k) || flags.count(k); }
    std::string get(const std::string& k, const std::string& def = "") const {
        auto it = values.find(k);
        return it == values.end() ? def : it->second;
    }
    long long getInt(const std::string& k, long long def) const {
        auto it = values.find(k);
        if (it == values.end()) return def;
        try {
            return std::stoll(it->second);
        } catch (const std::exception&) {
            std::cerr << "invalid number for --" << k << ": " << it->second << "\n";
            std::exit(2);
        }
    }
    std::string require(const std::string& k) const {
        auto it = values.find(k);
        if (it == values.end()) {
            std::cerr << "missing required --" << k << "\n";
            std::exit(2);
        }
        return it->second;
    }
};
