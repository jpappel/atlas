package index_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jpappel/atlas/pkg/index"
	pdfcpu_api "github.com/pdfcpu/pdfcpu/pkg/api"
	pdfcpu "github.com/pdfcpu/pdfcpu/pkg/pdfcpu"
	"github.com/pdfcpu/pdfcpu/pkg/pdfcpu/model"
)

const PDF_DOC = index.PDF_DOC

var pdfCpuConf *model.Configuration

func init() {
	pdfCpuConf = model.NewStatelessConfiguration()
	pdfCpuConf.Offline = true
}

// Create pdf with contents determined by pdfJson
func newTestPdf(ctx context.Context, workDir string, jsonPath string) (string, error) {
	basename := "base.pdf"
	path := filepath.Join(workDir, basename)

	if err := pdfcpu_api.CreateFile(ctx, "", jsonPath, path, nil); err != nil {
		return "", err
	}

	return path, nil
}

func newTestPdfWithProps(t *testing.T, jsonPath string, properties map[string]string) (string, error) {
	t.Helper()

	dir := t.TempDir()
	path, err := newTestPdf(t.Context(), dir, jsonPath)
	if err != nil {
		return "", err
	}

	return path, pdfcpu_api.AddPropertiesFile(t.Context(), path, path, properties, pdfCpuConf)
}

func TestParseMd(t *testing.T) {
	tests := []struct {
		name      string
		pathMaker func(t *testing.T) string
		parseOpts index.ParseOpts
		want      *index.Document
		wantErr   error
	}{
		{
			"title only header",
			func(t *testing.T) string {
				f, path := newTestFile(t, "title")
				defer f.Close()

				f.WriteString("---\ntitle: A title\n---\n")
				return path
			},
			index.ParseOpts{},
			&index.Document{Title: "A title"},
			nil,
		},
		{
			"tags",
			func(t *testing.T) string {
				f, path := newTestFile(t, "tags")
				defer f.Close()

				f.WriteString("---\n")
				f.WriteString("tags:\n")
				f.WriteString("- a\n")
				f.WriteString("- b\n")
				f.WriteString("- c\n")
				f.WriteString("---\n")

				return path
			},
			index.ParseOpts{},
			&index.Document{Tags: []string{"a", "b", "c"}},
			nil,
		},
		{
			"date",
			func(t *testing.T) string {
				f, path := newTestFile(t, "date")
				defer f.Close()

				f.WriteString("---\ndate: May 1, 2025\n---\n")

				return path
			},
			index.ParseOpts{},
			&index.Document{Date: time.Date(2025, time.May, 1, 0, 0, 0, 0, time.UTC)},
			nil,
		},
		{
			"single author",
			func(t *testing.T) string {
				f, path := newTestFile(t, "author")
				defer f.Close()

				f.WriteString("---\nauthor: Rob Pike\n---\n")

				return path
			},
			index.ParseOpts{},
			&index.Document{Authors: []string{"Rob Pike"}},
			nil,
		},
		{
			"multi author",
			func(t *testing.T) string {
				f, path := newTestFile(t, "author")
				defer f.Close()

				f.WriteString("---\nauthor:\n- Robert Griesemer\n- Rob Pike\n- Ken Thompson\n---\n")

				return path
			},
			index.ParseOpts{},
			&index.Document{Authors: []string{"Robert Griesemer", "Rob Pike", "Ken Thompson"}},
			nil,
		},
		{
			"meta",
			func(t *testing.T) string {
				f, path := newTestFile(t, "metadata")
				defer f.Close()

				f.WriteString("---\n")
				f.WriteString("unknownKey: value\n")
				f.WriteString("---\n")

				return path
			},
			index.ParseOpts{ParseMeta: true},
			&index.Document{OtherMeta: "unknownKey: value\n"},
			nil,
		},
		{
			"links",
			func(t *testing.T) string {
				f, path := newTestFile(t, "links")
				defer f.Close()

				f.WriteString("---\n")
				f.WriteString("title: Link test\n")
				f.WriteString("---\n")
				f.WriteString(`
				Here are some words in a *markdown* file.
				In this sentence there is a valid [hyperlink](https://jpappel.xyz).
				But in this sentence, the [link]() should not get parsed.
				The same is true for the [link](       	) in this sentence.
				There must be a nonwhitespace characters for a link to be a [valid link](   destination  )
				This is [a link](https://en.wikipedia.org/wiki/Hyperlink) on the same line as [another link](https://www.wikipedia.org/)
				`)

				return path
			},
			index.ParseOpts{ParseLinks: true},
			&index.Document{
				Title: "Link test",
				Links: []string{"https://jpappel.xyz", "destination",
				"https://en.wikipedia.org/wiki/Hyperlink", "https://www.wikipedia.org/"},
			},
			nil,
		},
		{
			"headings",
			func(t *testing.T) string {
				f, path := newTestFile(t, "headings")
				defer f.Close()

				f.WriteString("---\n")
				f.WriteString("title: Heading test\n")
				f.WriteString("---\n")
				f.WriteString("# A Heading\n")
				f.WriteString("##Another Heading\n")
				f.WriteString("### [Linked Heading](but no link parse)\n")
				return path
			},
			index.ParseOpts{ParseHeadings: true},
			&index.Document{
				Title:    "Heading test",
				Headings: "# A Heading\n##Another Heading\n### [Linked Heading]\n",
			},
			nil,
		},
		{
			"linked_headings",
			func(t *testing.T) string {
				f, path := newTestFile(t, "linked_headings")
				defer f.Close()

				f.WriteString("---\n")
				f.WriteString("title: Linked Heading Test\n")
				f.WriteString("---\n")

				f.WriteString("#[Top Level Heading](and its link)\n")
				f.WriteString("## [Second Level heading](  sometext  )\n")

				return path
			},
			index.ParseOpts{ParseLinks: true, ParseHeadings: true},
			&index.Document{
				Title:    "Linked Heading Test",
				Headings: "#[Top Level Heading]\n## [Second Level heading]\n",
				Links:    []string{"and its link", "sometext"},
			},
			nil,
		},
		{
			"bad tags",
			func(t *testing.T) string {
				f, path := newTestFile(t, "badtags")
				defer f.Close()

				f.WriteString("---\n")
				f.WriteString("tags:\n- good tag\n-bad tag\n")
				f.WriteString("---\n")

				return path
			},
			index.ParseOpts{},
			&index.Document{},
			index.ErrHeaderParse,
		},
		{
			"images",
			func(t *testing.T) string {
				f, path := newTestFile(t, "images")
				defer f.Close()

				f.WriteString("---\n")
				f.WriteString("title: Image test\n")
				f.WriteString("---\n")
				f.WriteString(`
				Here are some words in a *markdown* file.
				In this sentence there is a valid [hyperlink](https://jpappel.xyz).
				But in this sentence, the [link]() should not get parsed.
				The same is true for the [link](       	) in this sentence.
				There must be a nonwhitespace characters for a link to be a [valid link](   destination  )
				None of the above links should be parsed as images.
				Only ![](https://commons.wikimedia.org/wiki/File:Legendre.jpg) and ![some file](local/file.png) should be parsed.
				`)

				return path
			},
			index.ParseOpts{ParseImages: true},
			&index.Document{
				Title:  "Image test",
				Images: []string{"https://commons.wikimedia.org/wiki/File:Legendre.jpg", "local/file.png"},
			},
			nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := tt.pathMaker(t)
			tt.want.Path = path

			got, gotErr := index.ParseMd(path, tt.parseOpts)

			if !errors.Is(gotErr, tt.wantErr) {
				t.Errorf("Recieved unexpected error: want %v got %v", tt.wantErr, gotErr)
				return
			} else if gotErr != nil {
				return
			}

			if !got.DocumentBase.Equal(tt.want.DocumentBase) {
				t.Error("Recieved document base is not equal")
				t.Logf("Got  = %+v", got.DocumentBase)
				t.Logf("Want = %+v", tt.want.DocumentBase)
			} else if !got.Equal(*tt.want) {
				t.Error("Recieved document is not equal")
				t.Logf("Got  = %+v", got)
				t.Logf("Want = %+v", tt.want)
			}
		})
	}
}

func TestParsePdf(t *testing.T) {
	tests := []struct {
		name      string
		pathMaker func(t *testing.T) (string, error)
		opts      index.ParseOpts
		want      *index.Document
		wantErr   error
	}{
		{
			"Title Only",
			func(t *testing.T) (string, error) {
				properties := map[string]string{
					"Title": "a nice title",
				}
				return newTestPdfWithProps(t, "testdata/simpletext.json", properties)
			},
			index.ParseOpts{},
			&index.Document{DocType: PDF_DOC, Title: "a nice title"},
			nil,
		},
		{
			"title and authors",
			func(t *testing.T) (string, error) {
				properties := map[string]string{
					"Title":  "Abstract Algebra",
					"Author": strings.Join([]string{"David S. Dummit", "Richard M. Foote"}, "; "),
				}
				return newTestPdfWithProps(t, "testdata/simpletext.json", properties)
			},
			index.ParseOpts{},
			&index.Document{DocType: PDF_DOC, Title: "Abstract Algebra", Authors: []string{"David S. Dummit", "Richard M. Foote"}},
			nil,
		},
		// TODO: test creation date/filetime
		//       pdfcpu doesn't allow setting either of these fields directly
		{
			"keywords/tags",
			func(t *testing.T) (string, error) {
				properties := map[string]string{}
				keywords := []string{"redfish", "bluefish"}

				path, err := newTestPdfWithProps(t, "testdata/simpletext.json", properties)
				if err != nil {
					return "", err
				}

				if err := pdfcpu_api.AddKeywordsFile(t.Context(), path, "", keywords, pdfCpuConf); err != nil {
					return "", err
				}

				return path, nil
			},
			index.ParseOpts{},
			&index.Document{DocType: PDF_DOC, Tags: []string{"redfish", "bluefish"}},
			nil,
		},
		{
			"outline/table of contents",
			func(t *testing.T) (string, error) {
				properties := map[string]string{}

				path, err := newTestPdfWithProps(t, "testdata/simpletext.json", properties)
				if err != nil {
					return "", err
				}

				bookmarks := []pdfcpu.Bookmark{
					{
						Title:    "Top Level 1 UwU",
						PageFrom: 1,
						PageThru: 1,
						Kids: []pdfcpu.Bookmark{
							{Title: "UwU A", PageFrom: 1, PageThru: 1, Kids: []pdfcpu.Bookmark{
								{Title: "Deepest UwU", PageFrom: 1, PageThru: 1}},
							},
							{Title: "UwU B", PageFrom: 1, PageThru: 1},
						},
					},
					{Title: "Top Level 2 OwO", PageFrom: 1, PageThru: 1},
					{Title: "Top Level 3 MwM", PageFrom: 1, PageThru: 1},
				}
				if err := pdfcpu_api.AddBookmarksFile(t.Context(), path, "", bookmarks, false, pdfCpuConf); err != nil {
					return "", err
				}

				return path, nil
			},
			index.ParseOpts{ParseHeadings: true},
			&index.Document{DocType: PDF_DOC, Headings: "# Top Level 1 UwU\n## UwU A\n### Deepest UwU\n## UwU B\n# Top Level 2 OwO\n# Top Level 3 MwM"},
			nil,
		},
		{
			"links",
			func(t *testing.T) (string, error) {
				properties := map[string]string{}
				path, err := newTestPdfWithProps(t, "testdata/simpletext.json", properties)
				if err != nil {
					return "", err
				}

				annots := map[int][]model.AnnotationRenderer{
					1: {
						model.LinkAnnotation{URI: "https://fsf.org", SubType: model.AnnLink},
						model.LinkAnnotation{URI: "https://neovim.io", SubType: model.AnnLink},
						model.LinkAnnotation{URI: "mailto:mail@test.com", SubType: model.AnnLink},
					},
				}
				if err := pdfcpu_api.AddAnnotationsMapFile(t.Context(), path, "", annots, pdfCpuConf, true); err != nil {
					return "", err
				}

				return path, nil
			},
			index.ParseOpts{ParseLinks: true},
			&index.Document{DocType: PDF_DOC, Links: []string{
				"https://fsf.org", "https://neovim.io", "mailto:mail@test.com",
			}},
			nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path, err := tt.pathMaker(t)
			if err != nil {
				t.Fatal("Unable to create test pdf:", err)
			}
			tt.want.Path = path

			got, gotErr := index.ParsePdf(t.Context(), path, tt.opts, pdfCpuConf)
			if !errors.Is(gotErr, tt.wantErr) {
				t.Errorf("Recieved unexpected error: want %v got %v", tt.wantErr, gotErr)
				return
			}

			// if wanted filetime is uninitialized just copy it
			if tt.want.FileTime.Equal(time.Time{}) {
				tt.want.FileTime = got.FileTime
			}

			if !got.DocumentBase.Equal(tt.want.DocumentBase) {
				t.Error("Recieved document base is not equal")
				t.Logf("Got  = %+v", got.DocumentBase)
				t.Logf("Want = %+v", tt.want.DocumentBase)
			} else if !got.Equal(*tt.want) {
				t.Error("Recieved document is not equal")
				t.Logf("Got  = %+v", got)
				t.Logf("Want = %+v", tt.want)
			}
		})
	}
}
