// Build separately against each yyjson implementation. Single worker, no I/O
// in the measured loop. Latencies include document/output allocation and free.
#include <yyjson.h>
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <string>
#include <vector>
using Clock = std::chrono::steady_clock;

template<class F>
void measure(const char* corpus, const char* op, size_t bytes, F run) {
    std::vector<long long> ns(50000);
    for (int i=0; i<2000; ++i) run();
    auto cpu = std::clock();
    auto start = Clock::now();
    for (auto &n : ns) {
        auto t = Clock::now();
        run();
        n = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-t).count();
    }
    double wall = std::chrono::duration<double>(Clock::now()-start).count();
    double used = double(std::clock()-cpu)/CLOCKS_PER_SEC;
    std::sort(ns.begin(), ns.end());
    std::printf("%s,%s,%zu,%.1f,%.1f,%.1f,%lld\n", corpus, op, bytes,
                used*100/wall, used*1e9/ns.size(), ns.size()/wall, ns[ns.size()*99/100-1]);
}

void runBench(const char* name, std::string& json, yyjson_doc* doc, yyjson_mut_val* str) {
    measure(name,"read",json.size(),[&] {
        auto result = yyjson_read(json.data(), json.size(), 0);
        if (!result) std::abort();
        yyjson_doc_free(result);
    });
    measure(name,"write",json.size(),[&] {
        size_t len;
        auto out = yyjson_mut_val_write(str,0,&len);
        if (!out || len!=json.size()) std::abort();
        std::free(out);
    });
    measure(name,"rewrite",json.size(),[&] {
        size_t len;
        auto out = yyjson_write(doc,0,&len);
        if (!out || len!=json.size()) std::abort();
        std::free(out);
    });
}

void fields() {
    auto mut = yyjson_mut_doc_new(nullptr);
    auto obj = yyjson_mut_obj(mut);
    for (int i=0; i<192; ++i) {
        auto key = "field" + std::to_string(i);
        auto k = yyjson_mut_strcpy(mut,key.c_str());
        auto v = yyjson_mut_str(mut,i%2 ? "active" : "中文");
        if (!yyjson_mut_obj_add(obj,k,v)) std::abort();
    }
    size_t n;
    auto encoded = yyjson_mut_val_write(obj,0,&n);
    if (!encoded) std::abort();
    std::string json(encoded,n);
    std::free(encoded);
    auto doc = yyjson_read(json.data(),json.size(),0);
    if (!doc || yyjson_obj_size(yyjson_doc_get_root(doc)) != 192) std::abort();
    runBench("fields",json,doc,obj);
    yyjson_doc_free(doc);
    yyjson_mut_doc_free(mut);
}

void bench(const char* name, std::string unit) {
    std::string value;
    while (value.size()+unit.size() <= 4094) value += unit;
    value.resize(4094, 'x');

    auto mut = yyjson_mut_doc_new(nullptr);
    auto str = yyjson_mut_strn(mut, value.data(), value.size());
    if (!str) std::abort();
    size_t n;
    auto encoded = yyjson_mut_val_write(str,0,&n);
    if (!encoded) std::abort();
    std::string json(encoded,n);
    std::free(encoded);
    auto doc = yyjson_read(json.data(), json.size(), 0);
    if (!doc || yyjson_get_len(yyjson_doc_get_root(doc)) != value.size() ||
        value != yyjson_get_str(yyjson_doc_get_root(doc))) std::abort();
    runBench(name,json,doc,str);
    yyjson_doc_free(doc);
    yyjson_mut_doc_free(mut);
}

int main() {
    bench("zh","中文文章标题和正文内容测试。");
    bench("mixed","HTTP/2 中文博客 JSON 数据 2026。");
    bench("ascii","abcdefghijklmnopqrstuvwxyz");
    fields();
    bench("escape","abc\nxy\t\"id\"\\end\r");
    bench("four","🌏🙂🚀🍎");
    bench("emoji","中文博客🌏与表情🙂");
}
