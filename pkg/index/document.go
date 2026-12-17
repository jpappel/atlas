package index

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"context"
	"os"

	"github.com/goccy/go-yaml"
	"github.com/goccy/go-yaml/ast"
	"github.com/jpappel/atlas/pkg/util"

	pdfcpu_api "github.com/pdfcpu/pdfcpu/pkg/api"
	pdfcpu "github.com/pdfcpu/pdfcpu/pkg/pdfcpu"
	"github.com/pdfcpu/pdfcpu/pkg/pdfcpu/model"
	types "github.com/pdfcpu/pdfcpu/pkg/pdfcpu/types"
)

type DocType int

var ErrHeaderParse error = errors.New("Unable to parse YAML header")
var DocParseRegex *regexp.Regexp
var DocParsePdfConf *model.Configuration

const (
	MD_DOC = iota
	PDF_DOC
)

func (t DocType) String() string {
	switch t {
	case MD_DOC:
		return "md"
	case PDF_DOC:
		return "pdf"
	default:
		return "unknown"
	}
}

func NewDocType(s string) DocType {
	switch s {
	case "md":
		return MD_DOC
	case "pdf":
		return PDF_DOC
	default:
		return MD_DOC
	}
}

type DocumentBase struct {
	Path     string    `yaml:"-" json:"path"`
	Title    string    `yaml:"title" json:"title"`
	FileTime time.Time `yaml:"-" json:"filetime"`
	Headings string    `yaml:"-" json:"headings"`
	Authors  []string  `yaml:"-" json:"authors"`
	Tags     []string  `yaml:"tags,omitempty" json:"tags"`
	Links    []string  `yaml:"-" json:"links"`
}

type Document struct {
	DocumentBase `yaml:",inline"` // TODO: reabsorb this struct
	DocType      DocType          `yaml:"-" json:"doctype"`
	Date         time.Time        `yaml:"-" json:"date"`
	Images       []string         `yaml:"-" json:"images"`
	OtherMeta    string           `yaml:"-" json:"meta"`
	parseOpts    ParseOpts
}

type ParseOpts struct {
	ParseMeta       bool
	ParseHeadings   bool // TODO: rename to outline to better describe pdf and md structure
	ParseLinks      bool
	ParseImages     bool
	IgnoreDateError bool
	IgnoreMetaError bool
	IgnoreHidden    bool
}

type PdfDateParseError struct {
	s string
}

func (self *Document) MarshalYAML() ([]byte, error) {
	return yaml.Marshal(yaml.MapSlice{
		{Key: "path", Value: self.Path},
		{Key: "title", Value: self.Title},
		{Key: "date", Value: self.Date},
		{Key: "filetime", Value: self.FileTime},
		{Key: "authors", Value: self.Authors},
		{Key: "tags", Value: self.Tags},
		{Key: "links", Value: self.Links},
		{Key: "headings", Value: self.Headings},
		{Key: "meta", Value: self.OtherMeta},
		{Key: "images", Value: self.Images},
	})
}

func (self *Document) UnmarshalYAML(node ast.Node) error {
	// parse top level fields
	type alias Document
	if err := yaml.NodeToValue(node, (*alias)(self)); err != nil {
		return err
	}

	mapnode, ok := node.(*ast.MappingNode)
	if !ok {
		return ErrHeaderParse
	}

	ignored_keyPaths := map[string]bool{
		"$.title": true,
		"$.tags":  true,
	}

	buf := strings.Builder{}
	for _, kv := range mapnode.Values {
		k, v := kv.Key, kv.Value
		keyPath := k.GetPath()

		if ignored_keyPaths[keyPath] {
			continue
		}

		if keyPath == "$.date" {
			if err := self.parseDateNode(v); err != nil && !self.parseOpts.IgnoreDateError {
				return err
			}
		} else if keyPath == "$.author" {
			if err := self.parseAuthor(v); err != nil {
				return err
			}
		} else if self.parseOpts.ParseMeta {
			field, err := kv.MarshalYAML()
			if err != nil {
				if self.parseOpts.IgnoreMetaError {
					continue
				} else {
					return err
				}
			}
			buf.Write(field)
			buf.WriteByte('\n')
		}
	}

	self.OtherMeta = buf.String()

	return nil
}

func (self *Document) parseDateNode(node ast.Node) error {
	dateNode, ok := node.(*ast.StringNode)
	if !ok {
		return ErrHeaderParse
	}
	dateStr := dateNode.Value

	if dateStr == "" {
		return nil
	}

	if date, err := util.ParseDateTime(dateStr); err != nil {
		return fmt.Errorf("Unable to parse date: %s", dateNode.Value)
	} else {
		self.Date = date
	}

	return nil
}

func (self *Document) parseAuthor(node ast.Node) error {
	authorsNode, ok := node.(*ast.SequenceNode)
	if ok {
		self.Authors = make([]string, 0, len(authorsNode.Values))
		for _, authorNode := range authorsNode.Values {
			authorStrNode, ok := authorNode.(*ast.StringNode)
			if !ok {
				return ErrHeaderParse
			}
			self.Authors = append(self.Authors, authorStrNode.Value)
		}
	} else {
		authorNode, ok := node.(*ast.StringNode)
		if ok {
			self.Authors = []string{authorNode.Value}
		} else {
			return ErrHeaderParse
		}
	}

	return nil
}

func (docBase DocumentBase) Equal(other DocumentBase) bool {
	if len(docBase.Authors) != len(other.Authors) || len(docBase.Tags) != len(other.Tags) || len(docBase.Links) != len(other.Links) || docBase.Path != other.Path || docBase.Title != other.Title || docBase.Headings != other.Headings {
		return false
	}

	// assumes ordering of authors is meaningful
	if !slices.Equal(docBase.Authors, other.Authors) {
		return false
	}
	slices.Sort(docBase.Tags)
	slices.Sort(other.Tags)
	if !slices.Equal(docBase.Tags, other.Tags) {
		return false
	}

	slices.Sort(docBase.Links)
	slices.Sort(other.Links)
	if !slices.Equal(docBase.Links, other.Links) {
		return false
	}

	return true
}

func (self Document) Equal(other Document) bool {
	// NOTE: we ignore image ordering here since at the time of writing there
	//       is no way of reconstructing it when pulling from the database
	slices.Sort(self.Images)
	slices.Sort(other.Images)
	return self.DocType == other.DocType && self.DocumentBase.Equal(other.DocumentBase) && self.OtherMeta == other.OtherMeta && self.Date.Equal(other.Date) && slices.Equal(self.Images, other.Images)
}

func (e *PdfDateParseError) Error() string {
	return "Failed to pase datetime in PDF: " + e.s
}

func ParseMd(path string, opts ParseOpts) (*Document, error) {
	doc := &Document{DocType: MD_DOC, Path: path, parseOpts: opts}

	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	doc.FileTime = info.ModTime()

	pos := YamlHeaderPos(f)
	f.Seek(0, io.SeekStart)
	if pos < 0 {
		return nil, fmt.Errorf("Can't find YAML header in %s", path)
	}
	header := io.NewSectionReader(f, 0, pos)

	if err := yaml.NewDecoder(header).Decode(doc); err != nil {
		return nil, errors.Join(ErrHeaderParse, err)
	}

	// a lil peek inside never hurt
	if opts.ParseLinks || opts.ParseHeadings || opts.ParseImages {
		var buf bytes.Buffer
		f.Seek(pos, io.SeekStart)
		if _, err := io.Copy(&buf, f); err != nil {
			return nil, err
		}

		const (
			MATCH = iota
			LH_HEADING
			LH_LINK
			HEADING
			IMAGE
			LINK
		)

		// TODO: consider using treesitter to parse this semantically
		matches := DocParseRegex.FindAllSubmatch(buf.Bytes(), -1)
		b := strings.Builder{}
		for _, match := range matches {
			if opts.ParseHeadings {
				if len(match[LH_HEADING]) != 0 {
					b.Write(match[LH_HEADING])
					b.WriteByte('\n')
				} else if len(match[HEADING]) != 0 {
					b.Write(match[HEADING])
					b.WriteByte('\n')
				}
			}

			if opts.ParseImages {
				if len(match[IMAGE]) != 0 {
					doc.Images = append(doc.Images, string(match[IMAGE]))
				}
			}

			if opts.ParseLinks {
				if len(match[LH_LINK]) != 0 {
					doc.Links = append(doc.Links, string(match[LH_LINK]))
				} else if len(match[LINK]) != 0 {
					doc.Links = append(doc.Links, string(match[LINK]))
				}
			}
		}

		doc.Headings = b.String()
	}

	return doc, nil
}

// Parse a pdf into a document
func ParsePdf(ctx context.Context, path string, opts ParseOpts, pdfConf *model.Configuration) (*Document, error) {
	var pageRange []string
	pageRange = nil

	pdf := &Document{DocType: PDF_DOC, Path: path, parseOpts: opts}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	info, err := pdfcpu_api.PDFInfo(ctx, f, "FILENAME", pageRange, false, pdfConf)
	if err != nil {
		return nil, err
	}

	pdf.Title = info.Title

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
		toplevel, err := pdfcpu_api.Bookmarks(ctx, f, pdfConf)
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
		docAnnots, err := pdfcpu_api.Annotations(ctx, f, pageRange, pdfConf)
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

	if opts.ParseImages {
		images, err := pdfcpu_api.ListImages(ctx, f, pageRange, pdfConf)
		if err != nil {
			return nil, err
		}
		// NOTE: for some *interesting* reason pdfcpu prepends a string of how many
		//       images were found in the pdf to the slice, a data structure which
		//       already tracks its length...
		pdf.Images = images[1:]
	}

	return pdf, nil
}

func ParseDocs(paths []string, numWorkers uint, opts ParseOpts) (map[string]*Document, uint64) {
	jobs := make(chan string, numWorkers)
	results := make(chan *Document, numWorkers)
	docs := make(map[string]*Document, len(paths))
	wg := &sync.WaitGroup{}

	errCnt := &atomic.Uint64{}
	wg.Add(int(numWorkers))
	for range numWorkers {
		go func(jobs <-chan string, results chan<- *Document, wg *sync.WaitGroup) {
			for path := range jobs {
				var doc *Document
				var err error
				// NOTE: I assumed that the paths are in an optimal enough order
				//       so that checking the file extension is less expensive than
				//       splitting pdf's into their own queue.
				//       I'm guessing that a separate queue would shit up the file system access,
				//       but I could be very wrong. I am too lazy to benchmark properly :)
				if filepath.Ext(path) == ".pdf" {
					// TODO: change context to one with deadline, some pdfs are big boys and should timeout
					doc, err = ParsePdf(context.Background(), path, opts, DocParsePdfConf)
				} else {
					doc, err = ParseMd(path, opts)
				}

				if err != nil {
					slog.Warn("Error occured while parsing file",
						slog.String("path", path), slog.String("err", err.Error()),
					)
					errCnt.Add(1)
					continue
				}

				results <- doc
			}
			wg.Done()
		}(jobs, results, wg)
	}

	go func(jobs chan<- string, paths []string) {
		for _, path := range paths {
			jobs <- path
		}
		close(jobs)
	}(jobs, paths)

	go func(results chan *Document, wg *sync.WaitGroup) {
		wg.Wait()
		close(results)
	}(results, wg)

	for doc := range results {
		docs[doc.Path] = doc
	}

	return docs, errCnt.Load()
}

func init() {
	// hand rolled btw =D
	imagePattern := `!\[.*?\]\(\s*(?<image>.*?(?:\b|/))\s*\)`
	headingPattern := `(?:^|\n)(?<heading>#{1,6}.*)`
	linkPattern := `\[.*?\]\(\s*(?<link>.*?(?:\b|/))\s*\)`
	linkHeading := `(?:^|\n)(?<lh_heading>#{1,6}\s*\[.*?\])\(\s*(?<lh_link>.*?(?:\b|/))\s*\)`
	DocParseRegex = regexp.MustCompile(
		strings.Join([]string{linkHeading, headingPattern, imagePattern, linkPattern}, "|"),
	)

	// TODO: change to be user configurable
	DocParsePdfConf = model.NewStatelessConfiguration()
	DocParsePdfConf.Offline = true
}
