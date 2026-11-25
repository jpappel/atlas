package index_test

import (
	"errors"
	"testing"

	"github.com/jpappel/atlas/pkg/index"
)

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
				const title = "a nice title"
				// TODO: programatically create pdf using pdfcpu
				return "", nil
			},
			index.PdfParseOpts{Model: nil},
			&index.PdfDocument{Title: "a nice title"},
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
