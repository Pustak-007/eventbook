#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "eventbook/book.hpp"
#include "eventbook/render.hpp"
#include "eventbook/sha1.hpp"

namespace py = pybind11;
using namespace eventbook;

namespace {

py::dict to_dict(const Side& side) {
    py::dict out;
    side.ascending([&](std::int64_t price, std::int64_t size) { out[py::int_(price)] = size; });
    return out;
}

// The first candidate c for which SHA-1(before_bids + bids + before_asks + asks + after + c + tail)
// is the given digest.
std::optional<std::string> first_match(const Book& book, std::string_view digest,
                                       std::string_view before_bids, std::string_view before_asks,
                                       std::string_view after, std::string_view tail,
                                       const std::vector<std::string>& candidates) {
    thread_local std::string text;  // keeps its capacity: a book is several kilobytes of JSON
    text.assign(before_bids);
    append_levels(text, book.bids(), false);
    text += before_asks;
    append_levels(text, book.asks(), true);
    text += after;
    Sha1 started;
    started.update(text);
    for (const auto& candidate : candidates) {
        Sha1 attempt = started;
        attempt.update(candidate);
        attempt.update(tail);
        if (attempt.finish() == digest) return candidate;
    }
    return std::nullopt;
}

}  // namespace

PYBIND11_MODULE(_core, m) {
    m.doc() = "C++ order book and venue checksum. Use eventbook.fastbook instead of this module.";
    py::register_exception<OffGrid>(m, "OffGrid", PyExc_ValueError);

    py::class_<Book>(m, "Book")
        .def(py::init<std::int64_t>(), py::arg("tick"))
        .def("replace", &Book::replace, py::arg("bids"), py::arg("asks"))
        .def("set_level", &Book::set_level, py::arg("bid"), py::arg("price"), py::arg("size"))
        .def(
            "size_at",
            [](const Book& b, bool bid, std::int64_t price) {
                return (bid ? b.bids() : b.asks()).size_at(price);
            },
            py::arg("bid"), py::arg("price"))
        .def("regrid", &Book::regrid, py::arg("tick"))
        .def("best_bid", &Book::best_bid)
        .def("best_ask", &Book::best_ask)
        .def("is_crossed", &Book::is_crossed)
        .def("is_empty", [](const Book& b) { return b.bids().empty() && b.asks().empty(); })
        .def("first_match", &first_match)
        .def_property_readonly("tick", &Book::tick)
        .def_property_readonly("bids", [](const Book& b) { return to_dict(b.bids()); })
        .def_property_readonly("asks", [](const Book& b) { return to_dict(b.asks()); });

    m.def("to_text", [](std::int64_t micro) {
        if (micro < 0) throw std::invalid_argument("negative");
        std::string out;
        append_decimal(out, micro);
        return out;
    });
    m.def("sha1_hex", [](const std::vector<std::string>& parts) {
        Sha1 hasher;
        for (const auto& part : parts) hasher.update(part);
        return hasher.finish();
    });
}
