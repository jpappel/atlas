package index

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/goccy/go-yaml"
)

var ErrHeaderParse error = errors.New("Unable to parse YAML header")
var DocParseRegex *regexp.Regexp

type InfoPath struct {
	Path string
	Info os.FileInfo
}

type Index struct {
	Root      string // root directory for searching
	Documents map[string]*MdDocument
	Filters   []DocFilter
}

func (idx Index) String() string {
	b := strings.Builder{}
	fmt.Fprintf(&b, "%s Documents[%d]\n", idx.Root, len(idx.Documents))
	fmt.Fprintf(&b, "Filters[%d]: ", len(idx.Filters))

	for i, docFilter := range idx.Filters {
		b.WriteString(docFilter.Name)
		if i != len(idx.Filters) {
			b.WriteByte(',')
		}
	}

	return b.String()
}

var _ yaml.NodeUnmarshaler = (*MdDocument)(nil)
var _ yaml.BytesMarshaler = (*MdDocument)(nil)

func visit(file InfoPath, visitQueue chan<- InfoPath, filterQueue chan<- InfoPath, ignoreHidden bool, wg *sync.WaitGroup) {
	// TODO: extract error out of function

	if ignoreHidden && path.Base(file.Path)[0] == '.' {
		wg.Done()
		return
	}

	if file.Info.IsDir() {
		entries, err := os.ReadDir(file.Path)
		if err != nil {
			panic(err)
		}
		wg.Add(len(entries))
		for _, entry := range entries {
			entryInfo, err := entry.Info()
			if err != nil {
				panic(err)
			}
			// PERF: prevents deadlock but introduces an additional goroutine overhead per file
			go func(path string) {
				visitQueue <- InfoPath{Path: path, Info: entryInfo}
			}(file.Path + "/" + entry.Name())
		}
	} else if file.Info.Mode().IsRegular() {
		filterQueue <- file
	}

	wg.Done()
}

func workerTraverse(wg *sync.WaitGroup, ignoreHidden bool, visitQueue chan InfoPath, filterQueue chan<- InfoPath) {
	for work := range visitQueue {
		visit(work, visitQueue, filterQueue, ignoreHidden, wg)
	}
}

func (idx Index) Traverse(numWorkers uint, ignoreHidden bool) []string {
	if numWorkers == 0 {
		panic(fmt.Sprint("Invalid number of workers: ", numWorkers))
	}
	docs := make([]string, 0)

	rootInfo, err := os.Stat(idx.Root)
	if err != nil {
		panic(err)
	}

	jobs := make(chan InfoPath, numWorkers)
	filterQueue := make(chan InfoPath, numWorkers)

	activeJobs := &sync.WaitGroup{}

	for range numWorkers {
		go workerTraverse(activeJobs, ignoreHidden, jobs, filterQueue)
	}

	activeJobs.Add(1)
	jobs <- InfoPath{Path: idx.Root, Info: rootInfo}

	go func() {
		activeJobs.Wait()
		close(jobs)
		close(filterQueue)
	}()

	for doc := range filterQueue {
		docs = append(docs, doc.Path)
	}

	return docs
}

func (idx Index) FilterOne(path string) bool {
	info, err := os.Stat(string(path))
	if err != nil {
		return false
	}

	f, err := os.Open(string(path))
	if err != nil {
		return false
	}
	defer f.Close()

	for _, docFilter := range idx.Filters {
		if !docFilter.Filter(InfoPath{string(path), info}, f) {
			return false
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return false
		}
	}
	return true
}

func (idx Index) Filter(paths []string, numWorkers uint) []string {
	fPaths := make([]string, 0, len(paths))
	jobs := make(chan string, numWorkers)
	accepted := make(chan string, numWorkers)
	wg := &sync.WaitGroup{}

	wg.Add(int(numWorkers))
	for range numWorkers {
		go func(jobs <-chan string, accepted chan<- string, wg *sync.WaitGroup) {
			for path := range jobs {
				if idx.FilterOne(path) {
					accepted <- path
				}
			}
			wg.Done()
		}(jobs, accepted, wg)
	}

	go func(jobs chan<- string) {
		for _, path := range paths {
			jobs <- path
		}
		close(jobs)
	}(jobs)

	go func() {
		wg.Wait()
		close(accepted)
	}()

	for path := range accepted {
		fPaths = append(fPaths, path)
	}

	return fPaths
}

// Create a comparison function for documents by field.
// Allowed fields: path,title,date,filetime,meta
func NewDocCmp(field string, reverse bool) (func(*MdDocument, *MdDocument) int, bool) {
	descMod := 1
	if reverse {
		descMod = -1
	}
	switch field {
	case "path":
		return func(a, b *MdDocument) int {
			return descMod * strings.Compare(a.Path, b.Path)
		}, true
	case "title":
		return func(a, b *MdDocument) int {
			return descMod * strings.Compare(a.Title, b.Title)
		}, true
	case "date":
		return func(a, b *MdDocument) int {
			return descMod * a.Date.Compare(b.Date)
		}, true
	case "filetime":
		return func(a, b *MdDocument) int {
			return descMod * a.FileTime.Compare(b.FileTime)
		}, true
	case "meta":
		return func(a, b *MdDocument) int {
			return descMod * strings.Compare(a.OtherMeta, b.OtherMeta)
		}, true
	case "headings":
		return func(a, b *MdDocument) int {
			return descMod * strings.Compare(a.Headings, b.Headings)
		}, true
	}

	return nil, false
}

func ParseDoc(path string, opts ParseOpts) (*MdDocument, error) {
	doc := &MdDocument{Path: path, parseOpts: opts}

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

	if opts.ParseLinks || opts.ParseHeadings {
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
			LINK
		)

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

func ParseDocs(paths []string, numWorkers uint, opts ParseOpts) (map[string]*MdDocument, uint64) {
	jobs := make(chan string, numWorkers)
	results := make(chan *MdDocument, numWorkers)
	docs := make(map[string]*MdDocument, len(paths))
	wg := &sync.WaitGroup{}

	errCnt := &atomic.Uint64{}
	wg.Add(int(numWorkers))
	for range numWorkers {
		go func(jobs <-chan string, results chan<- *MdDocument, wg *sync.WaitGroup) {
			for path := range jobs {
				doc, err := ParseDoc(path, opts)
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

	go func(results chan *MdDocument, wg *sync.WaitGroup) {
		wg.Wait()
		close(results)
	}(results, wg)

	for doc := range results {
		docs[doc.Path] = doc
	}

	return docs, errCnt.Load()
}

func init() {
	headingPattern := `(?:^|\n)(?<heading>#{1,6}.*)`
	linkPattern := `\[.*\]\(\s*(?<link>.*(?:\b|/))\s*\)`
	linkHeading := `(?:^|\n)(?<lh_heading>#{1,6}\s*\[.*\])\(\s*(?<lh_link>.*(?:\b|/))\s*\)`
	DocParseRegex = regexp.MustCompile(
		linkHeading + "|" +
			headingPattern + "|" +
			linkPattern,
	)
}
