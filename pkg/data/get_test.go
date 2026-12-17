package data_test

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/jpappel/atlas/pkg/data"
	"github.com/jpappel/atlas/pkg/index"
)

func singleDoc(t *testing.T) *sql.DB {
	t.Helper()
	db := data.NewMemDB("test")

	if _, err := db.Exec(`
	INSERT INTO Documents (path, docType, title, date, fileTime, headings)
	VALUES ("/file", "md", "A file", 1, 2, '# A Heading' || CHAR(10))
	`); err != nil {
		t.Fatal("err inserting doc:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO Authors (author)
	VALUES ("jp")
	`); err != nil {
		t.Fatal("err inserting author:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO Tags (tag)
	VALUES ("foo"), ("bar"), ("baz"), ("oof")
	`); err != nil {
		t.Fatal("err inserting tags:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO DocumentAuthors (docId, authorId)
	VALUES (1, 1)
	`); err != nil {
		t.Fatal("err inserting docAuthors:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO DocumentTags (docId, tagId)
	VALUES (1,1), (1,2), (1,3), (1,4)
	`); err != nil {
		t.Fatal("err inserting docTags:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO Links (docId, link)
	VALUES (1, 'link1'), (1, 'link2')
	`); err != nil {
		t.Fatal("err inserting links:", err)
	}
	if _, err := db.Exec(`
	INSERT INTO Images (docId, image)
	VALUES (1, 'latoillette.jpg'), (1, 'labsinthe.png')
	`); err != nil {
		t.Fatal("err inserting images:", err)
	}

	return db
}

func multiDoc(t *testing.T) *sql.DB {
	t.Helper()
	db := data.NewMemDB("test")

	if _, err := db.Exec(`
	INSERT INTO Documents (path, docType, title, date, fileTime, headings)
	VALUES ("/notes/anote.md", "md", "A note", 1, 2, '#Top Level' || CHAR(10) || '## Second Level' || CHAR(10)),
		   ("README.md", "md", "read this file!", 3, 4, NULL)
	`); err != nil {
		t.Fatal("err inserting doc:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO Authors (author)
	VALUES ("jp"), ("anonymous")
	`); err != nil {
		t.Fatal("err inserting author:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO Tags (tag)
	VALUES ("foo"), ("bar"), ("baz"), ("oof")
	`); err != nil {
		t.Fatal("err inserting tags:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO DocumentAuthors (docId, authorId)
	VALUES (1, 1), (2, 2), (2, 1)
	`); err != nil {
		t.Fatal("err inserting docAuthors:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO DocumentTags (docId, tagId)
	VALUES (1,1), (2,2), (1,3), (2,4)
	`); err != nil {
		t.Fatal("err inserting docTags:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO Links (docId, link)
	VALUES (1, '/home'), (2, 'rsync://rsync.kernel.org/pub/')
	`); err != nil {
		t.Fatal("err inserting links:", err)
	}

	if _, err := db.Exec(`
	INSERT INTO Images (docId, image)
	VALUES (1, 'wood_lane.png'), (2, 'the_sheltered_path.png')
	`); err != nil {
		t.Fatal("err inserting images:", err)
	}

	return db
}

func TestFill_Get(t *testing.T) {
	tests := []struct {
		name    string
		newFill func(t *testing.T) data.Fill
		want    index.Document
		wantErr error
	}{
		{
			"single doc",
			func(t *testing.T) data.Fill {
				t.Helper()
				return data.Fill{Path: "/file", Db: singleDoc(t)}
			},
			index.Document{
				Path:     "/file",
				DocType:  index.MD_DOC,
				Title:    "A file",
				Date:     time.Unix(1, 0),
				FileTime: time.Unix(2, 0),
				Authors:  []string{"jp"},
				Tags:     []string{"foo", "bar", "oof", "baz"},
				Links:    []string{"link1", "link2"},
				Images:   []string{"latoillette.jpg", "labsinthe.png"},
				Headings: "# A Heading\n",
			},
			nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := tt.newFill(t)
			got, gotErr := f.Get(t.Context())

			if !errors.Is(gotErr, tt.wantErr) {
				t.Fatalf("Recieved unexpected error: got %v want %v", gotErr, tt.wantErr)
			} else if gotErr != nil {
				return
			}

			if !got.Equal(tt.want) {
				t.Errorf("Get() = %+v\nWant %+v", got, tt.want)
			}
		})
	}
}

func TestFillMany_Get(t *testing.T) {
	tests := []struct {
		name        string
		newFillMany func(t *testing.T) data.FillMany
		want        map[string]*index.Document
		wantErr     error
	}{
		{
			"multi doc",
			func(t *testing.T) data.FillMany {
				t.Helper()
				return data.FillMany{Db: multiDoc(t)}
			},
			map[string]*index.Document{
				"/notes/anote.md": {
					Path:     "/notes/anote.md",
					DocType:  index.MD_DOC,
					Title:    "A note",
					Date:     time.Unix(1, 0),
					FileTime: time.Unix(2, 0),
					Authors:  []string{"jp"},
					Tags:     []string{"foo", "baz"},
					Headings: "#Top Level\n## Second Level\n",
					Links:    []string{"/home"},
					Images: []string{"wood_lane.png"},
				},
				"README.md": {
					Path:     "README.md",
					DocType:  index.MD_DOC,
					Title:    "read this file!",
					Date:     time.Unix(3, 0),
					FileTime: time.Unix(4, 0),
					Authors:  []string{"anonymous", "jp"},
					Tags:     []string{"bar", "oof"},
					Links:    []string{"rsync://rsync.kernel.org/pub/"},
					Images:   []string{"the_sheltered_path.png"},
				},
			},
			nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			f := tt.newFillMany(t)

			got, gotErr := f.Get(ctx)
			if !errors.Is(gotErr, tt.wantErr) {
				t.Fatalf("Recieved unexpected error: got %v want %v", gotErr, tt.wantErr)
			} else if gotErr != nil {
				return
			}

			if len(tt.want) != len(got) {
				t.Errorf("Recieved incorrect amount of documents: got %d want %d", len(got), len(tt.want))
			}

			for path, wantDoc := range tt.want {
				gotDoc, ok := got[path]
				if !ok {
					t.Errorf("Can't find %s in recieved docs", path)
					continue
				}

				if !gotDoc.Equal(*wantDoc) {
					t.Errorf("%s not equal %+v\nWant %+v", path, gotDoc, wantDoc)
				}
			}
		})
	}
}
