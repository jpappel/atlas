package index

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"

	pdfcpu_api "github.com/pdfcpu/pdfcpu/pkg/api"
	pdfcpu "github.com/pdfcpu/pdfcpu/pkg/pdfcpu"
	"github.com/pdfcpu/pdfcpu/pkg/pdfcpu/model"
	types "github.com/pdfcpu/pdfcpu/pkg/pdfcpu/types"
)

type PdfDateParseError struct {
	s string
}

type PdfDocument struct {
	DocumentBase `yaml:",inline"`
	PageCount    int      `json:"pagecount"`
	Images       []string `json:"images"`
	parseOpts    PdfParseOpts
}

type PdfParseOpts struct {
	ParseOpts
	Model *model.Configuration
}

func (e *PdfDateParseError) Error() string {
	return "Failed to pase datetime in PDF: " + e.s
}

func (self PdfDocument) Equal(other PdfDocument) bool {
	return self.DocumentBase.Equal(other.DocumentBase) && self.PageCount == other.PageCount && slices.Equal(self.Images, other.Images)
}

func ParsePdf(ctx context.Context, path string, opts PdfParseOpts) (*PdfDocument, error) {
	// TODO: set configure mode
	// 		disable internet
	var pageRange []string
	pageRange = nil

	pdf := &PdfDocument{Path: path, parseOpts: opts}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	info, err := pdfcpu_api.PDFInfo(ctx, f, "FILENAME", pageRange, false, opts.Model)
	if err != nil {
		return nil, err
	}

	pdf.Title = info.Title
	pdf.PageCount = info.PageCount

	if info.CreationDate != "" {
		var ok bool
		pdf.FileTime, ok = types.DateTime(info.CreationDate, false)
		if !ok && !opts.IgnoreDateError {
			return nil, &PdfDateParseError{info.CreationDate}
		}
	} else if info.ModificationDate != "" {
		var ok bool
		pdf.FileTime, ok = types.DateTime(info.ModificationDate, false)
		if !ok && !opts.IgnoreDateError {
			return nil, &PdfDateParseError{info.ModificationDate}
		}
	} else {
		if finfo, err := f.Stat(); err != nil {
			return nil, err
		} else {
			pdf.FileTime = finfo.ModTime()
		}
	}

	if strings.TrimSpace(info.Author) == "" {
		pdf.Authors = nil
	} else {
		// TODO: check if this is the standard for delimiting multiple authors
		authors := strings.Split(info.Author, ";")
		trimmedAuthors := make([]string, len(authors))
		for i, author := range authors {
			trimmedAuthors[i] = strings.TrimSpace(author)
		}
		pdf.Authors = trimmedAuthors
	}
	pdf.Tags = info.Keywords

	// TODO: consider placing page numbers in field
	if opts.ParseHeadings {
		toplevel, err := pdfcpu_api.Bookmarks(ctx, f, opts.Model)
		if err != nil {
			return nil, err
		}

		depth := 1
		b := strings.Builder{}
		stack := make([]pdfcpu.Bookmark, 0, 8)
		// reverse iteration is needed to preserve heading ordering
		for i, root_bm := range toplevel {
			b.WriteString("# ")
			b.WriteString(root_bm.Title)

			if len(root_bm.Kids) != 0 {
				b.WriteByte('\n')
				depth += 1
				for _, kid := range slices.Backward(root_bm.Kids) {
					stack = append(stack, kid)
				}
			} else {
				if i != len(toplevel)-1 {
					b.WriteByte('\n')
				}
				continue
			}

			for len(stack) != 0 {
				bm := stack[len(stack)-1]
				stack = stack[:len(stack)-1]

				for range depth {
					b.WriteByte('#')
				}
				b.WriteByte(' ')
				b.WriteString(bm.Title)
				b.WriteByte('\n')

				if len(bm.Kids) != 0 {
					depth += 1
					for _, kid := range slices.Backward(bm.Kids) {
						stack = append(stack, kid)
					}
				} else {
					depth -= 1
				}
			}
		}

		pdf.Headings = b.String()
	}

	// TODO: get links
	if opts.ParseLinks {
		docAnnots, err := pdfcpu_api.Annotations(ctx, f, pageRange, opts.Model)
		if err != nil {
			return nil, err
		}
		// TODO: come up with sane names for this evil api
		for _, pageAnnots := range docAnnots {
			for annotType, annot := range pageAnnots {
				if annotType == model.AnnLink {
					for _, a := range annot.Map {
						linkAnnot, ok := a.(model.LinkAnnotation)
						if !ok {
							f.Close()
							panic("annotation is not a link annotation! It really is a:" +
								model.AnnotTypeStrings[a.Type()])
						}
						if len(linkAnnot.URI) > 0 {
							pdf.Links = append(pdf.Links, linkAnnot.URI)
						} else if linkAnnot.Dest != nil {
							pdf.Links = append(pdf.Links, fmt.Sprintf("Page %d %s", linkAnnot.Dest.PageNr, linkAnnot.Dest))
						}
					}
				}
			}
		}
	}

	images, err := pdfcpu_api.ListImages(ctx, f, pageRange, opts.Model)
	if err != nil {
		return nil, err
	}
	// NOTE: for some *interesting* reason pdfcpu prepends a string of how many
	//       images were found in the pdf to the slice, a data structure which
	//       already tracks its length...
	pdf.Images = images[1:]

	return pdf, nil
}
