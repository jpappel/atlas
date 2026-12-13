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

func TestParsePdf(t *testing.T) {
	tests := []struct {
		name      string
		pathMaker func(t *testing.T) (string, error)
		opts      index.PdfParseOpts
		want      *index.PdfDocument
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
			index.PdfParseOpts{Model: nil},
			&index.PdfDocument{Title: "a nice title", PageCount: 1},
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
			index.PdfParseOpts{},
			&index.PdfDocument{Title: "Abstract Algebra", PageCount: 1, Authors: []string{"David S. Dummit", "Richard M. Foote"}},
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
			index.PdfParseOpts{},
			&index.PdfDocument{Tags: []string{"redfish", "bluefish"}, PageCount: 1},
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
			index.PdfParseOpts{ParseHeadings: true},
			&index.PdfDocument{PageCount: 1, Headings: "# Top Level 1 UwU\n## UwU A\n### Deepest UwU\n## UwU B\n# Top Level 2 OwO\n# Top Level 3 MwM"},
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
			index.PdfParseOpts{ParseLinks: true},
			&index.PdfDocument{PageCount: 1, Links: []string{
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

			got, gotErr := index.ParsePdf(t.Context(), path, tt.opts)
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
