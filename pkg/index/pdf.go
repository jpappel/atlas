package index

import (
	"context"
	"os"
	"slices"
	"strings"

	"github.com/jpappel/atlas/pkg/util"
	pdfcpu "github.com/pdfcpu/pdfcpu/pkg/api"
	"github.com/pdfcpu/pdfcpu/pkg/pdfcpu/model"
)

type Bookmark struct {
	Text     string
	Children *[]Bookmark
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

	info, err := pdfcpu.PDFInfo(ctx, f, "FILENAME", pageRange, false, opts.Model)
	if err != nil {
		return nil, err
	}

	pdf.Title = info.Title
	pdf.PageCount = info.PageCount
	if info.ModificationDate == "" {
		if finfo, err := f.Stat(); err != nil {
			return nil, err
		} else {
			pdf.FileTime = finfo.ModTime()
		}
	} else {
		// TODO: change this to only accpet the default pdf modification date format
		pdf.FileTime, err = util.ParseDateTime(info.ModificationDate)
		if err != nil && !opts.IgnoreDateError {
			return nil, err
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

	// is hierarchical tree
	// if opts.ParseHeadings {
	// 	// TODO: figure out proper storage format
	// 	bookmarks, err := pdfcpu.Bookmarks(ctx, f, opts.Model)
	// 	if err != nil {
	// 		return nil, err
	// 	}
	// }

	// TODO: get links
	// if opts.ParseLinks {
	// 	annots, err := pdfcpu.Annotations(ctx, f, pageRange, opts.Model)
	// 	if err != nil {
	// 		return nil, err
	// 	}
	// 	for k, v := range annots {
	// 		model.PgAnnots
	// 	}
	// }

	images, err := pdfcpu.ListImages(ctx, f, pageRange, opts.Model)
	if err != nil {
		return nil, err
	}
	pdf.Images = images

	return pdf, nil
}
