pkgdown::build_site_github_pages(examples = FALSE)

# pkgdown skips its reference hooks when examples are disabled.
withr::with_dir("docs/reference", {
  source("../../pkgdown/post-reference.R", local = TRUE)

  reader <- xml2::read_html("SharingReader.html")
  ids <- xml2::xml_attr(xml2::xml_find_all(reader, "//*[@id]"), "id")
  unique_ids <- names(which(table(ids) == 1L))

  # Compare each method's label and destination with the parent's own index.
  method_links <- function(page, prefix) {
    links <- xml2::xml_find_all(
      xml2::read_html(page),
      sprintf(
        "//a[normalize-space() and starts-with(@href, '%s#method-')]",
        prefix
      )
    )
    targets <- sub(".*#", "", xml2::xml_attr(links, "href"))
    broken <- setdiff(targets, unique_ids)
    if (length(broken)) {
      stop("Missing or ambiguous target in ", page, " for ", toString(broken))
    }
    # roxygen2 7 includes the package name on inherited method labels.
    labels <- sub("^delta\\.sharing::", "", xml2::xml_text(links))
    methods <- sub("^method-(SharingReader-)?", "", targets)
    sort(paste(labels, methods))
  }

  expected <- method_links("SharingReader.html", "")
  for (page in c("SharingSnapshot.html", "SharingChanges.html")) {
    inherited <- method_links(page, "SharingReader.html")
    if (!length(expected) || !identical(inherited, expected)) {
      stop("Inherited links in ", page, " do not match SharingReader.html")
    }
  }
})
