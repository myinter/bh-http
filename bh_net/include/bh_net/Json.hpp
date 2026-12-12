#pragma once

#include <yyjson.h>
#include <cstdlib>
#include <memory>
#include <string_view>

namespace bh_net::json {

// Parsed documents own their strings. A null document signals invalid input;
// a valid JSON null has a non-null document and a YYJSON_TYPE_NULL root.
struct FreeDoc { void operator()(yyjson_doc* p) const { yyjson_doc_free(p); } };
struct FreeMutable { void operator()(yyjson_mut_doc* p) const { yyjson_mut_doc_free(p); } };
using Document = std::unique_ptr<yyjson_doc, FreeDoc>;
using MutableDocument = std::unique_ptr<yyjson_mut_doc, FreeMutable>;

inline Document parse(std::string_view data) {
    if (data.empty()) return {};
    return Document(yyjson_read(data.data(), data.size(), YYJSON_READ_NOFLAG));
}

// The writer buffer lives until the synchronous consumer copies or frames it.
class Encoded {
    std::size_t size_ = 0;
    std::unique_ptr<char, decltype(&std::free)> data_;
public:
    explicit Encoded(const yyjson_val* value)
        : data_(yyjson_val_write(value, YYJSON_WRITE_NOFLAG, &size_), std::free) {}
    explicit Encoded(const yyjson_mut_val* value)
        : data_(yyjson_mut_val_write(value, YYJSON_WRITE_NOFLAG, &size_), std::free) {}
    explicit operator bool() const noexcept { return data_ != nullptr; }
    std::string_view view() const noexcept { return data_ ? std::string_view(data_.get(), size_) : std::string_view{}; }
};

} // namespace bh_net::json
