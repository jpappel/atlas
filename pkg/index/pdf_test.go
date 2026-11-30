package index_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/jpappel/atlas/pkg/index"
	pdfcpu "github.com/pdfcpu/pdfcpu/pkg/api"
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

	if err := pdfcpu.CreateFile(ctx, "", jsonPath, path, nil); err != nil {
		return "", err
	}

	return path, nil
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
				t.Helper()

				dir := t.TempDir()
				path, err := newTestPdf(t.Context(), dir, "testdata/simpletext.json")
				if err != nil {
					return "", err
				}

				properties := map[string]string{
					"Title": "a nice title",
				}

				return path, pdfcpu.AddPropertiesFile(t.Context(), path, path, properties, pdfCpuConf)
			},
			index.PdfParseOpts{Model: nil},
			&index.PdfDocument{Title: "a nice title", PageCount: 1},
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
