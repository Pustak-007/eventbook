#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

#include <cstdint>
#include <string>
#include <string_view>

#include "eventbook/book.hpp"
#include "eventbook/render.hpp"

namespace py = pybind11;
using namespace eventbook;

namespace {

py::dict to_dict(const Side& side) {
    py::dict out;
    side.ascending([&](std::int64_t price, std::int64_t size) { out[py::int_(price)] = size; });
    return out;
}

// before_bids + bids + before_asks + asks + after, which is the venue's JSON of the whole book.
py::bytes render(const Book& book, std::string_view before_bids, std::string_view before_asks,
                 std::string_view after) {
    thread_local std::string text;  // keeps its capacity: a book is several kilobytes of JSON
    text.assign(before_bids);
    append_levels(text, book.bids(), false);
    text += before_asks;
    append_levels(text, book.asks(), true);
    text += after;
    return py::bytes(text);
}

}  // namespace

PYBIND11_MODULE(_core, m) {
    m.doc() = "C++ order book. Use eventbook.fastbook instead of this module.";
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
        .def("render", &render, py::arg("before_bids"), py::arg("before_asks"), py::arg("after"))
        .def_property_readonly("tick", &Book::tick)
        .def_property_readonly("bids", [](const Book& b) { return to_dict(b.bids()); })
        .def_property_readonly("asks", [](const Book& b) { return to_dict(b.asks()); });

    m.def("to_text", [](std::int64_t micro) {
        if (micro < 0) throw std::invalid_argument("negative");
        std::string out;
        append_decimal(out, micro);
        return out;
    });
}
