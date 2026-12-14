# pkgdown links inherited R6 methods as #method-name. Keep these permalinks
# beside roxygen2's class-qualified targets, including for Markdown readers.
if (file.exists("SharingReader.html")) {
  reader <- xml2::read_html("SharingReader.html")
  targets <- xml2::xml_find_all(reader, "//*[@id]")
  ids <- xml2::xml_attr(targets, "id")
  aliases <- sub("^method-SharingReader-", "method-", ids)
  missing <- !aliases %in% ids

  if (any(missing)) {
    purrr::walk2(targets[missing], aliases[missing], function(target, id) {
      xml2::xml_add_sibling(target, "a", id = id, .where = "before")
    })
    xml2::write_html(reader, "SharingReader.html", options = character())
  }
}
