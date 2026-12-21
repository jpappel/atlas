package query_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jpappel/atlas/pkg/data"
	"github.com/jpappel/atlas/pkg/query"
	"github.com/jpappel/atlas/pkg/util"
)

// build an approximate using fuzz `BETWEEN <start> AND <stop>`
func approxOrd(t time.Time) string {
	start, stop := util.FuzzDatetime(t)
	return fmt.Sprintf("BETWEEN %d AND %d", start.Unix(), stop.Unix())
}

func TestClause_Compile(t *testing.T) {
	tests := []struct {
		name    string
		root    *query.Clause
		want    query.CompilationArtifact
		wantErr error
	}{
		{
			name: "regex",
			root: &query.Clause{
				Operator: query.COP_AND,
				Statements: query.Statements{
					{
						Negated:  false,
						Category: query.CAT_AUTHOR,
						Operator: query.OP_RE,
						Value:    query.StringValue{S: "foo.*"},
					},
				},
			},
			want: query.CompilationArtifact{
				Query: "( author IS NOT NULL AND author REGEXP ? ) ",
				Args:  []any{"foo.*"},
			},
			wantErr: nil,
		},
		{
			name: "ordered approximate",
			root: &query.Clause{
				Operator: query.COP_AND,
				Statements: []query.Statement{
					{
						Negated:  false,
						Category: query.CAT_DATE,
						Operator: query.OP_AP,
						Value: query.DatetimeValue{D: time.Date(
							2025, time.January, 1,
							0, 0, 0, 0,
							time.UTC,
						)},
					},
				},
			},
			want: query.CompilationArtifact{
				Query: "date " + approxOrd(time.Date(
					2025, time.January, 1,
					0, 0, 0, 0,
					time.UTC,
				)) + " ",
			},
			wantErr: nil,
		},
		{
			name: "set approximate",
			root: &query.Clause{
				Operator: query.COP_AND,
				Statements: query.Statements{
					{
						Category: query.CAT_AUTHOR,
						Operator: query.OP_AP,
						Value:    query.StringValue{"ZZ Packer"},
					},
				},
			},
			want: query.CompilationArtifact{
				Query: "( author IS NOT NULL AND author MATCH ? ) ",
				Args:  []any{`"ZZ Packer"`},
			},
			wantErr: nil,
		},
		{
			name: "fts approximate",
			root: &query.Clause{
				Operator: query.COP_AND,
				Statements: query.Statements{
					{
						Category: query.CAT_TITLE,
						Operator: query.OP_AP,
						Value:    query.StringValue{S: "Drinking Coffee Else"},
					},
				},
			},
			want: query.CompilationArtifact{
				Query: "( title IS NOT NULL AND title MATCH ? ) ",
				Args:  []any{`"Drinking Coffee Else"`},
			},
			wantErr: nil,
		},
		{
			name: "set inclusion/exclusion",
			root: &query.Clause{
				Operator: query.COP_AND,
				Statements: []query.Statement{
					{
						Category: query.CAT_TAGS,
						Operator: query.OP_EQ,
						Value:    query.StringValue{"abc"},
					},
					{
						Category: query.CAT_TAGS,
						Operator: query.OP_EQ,
						Value:    query.StringValue{"def"},
					},
					{
						Category: query.CAT_AUTHOR,
						Operator: query.OP_NE,
						Value:    query.StringValue{"ghi"},
					},
				},
			},
			want: query.CompilationArtifact{
				Query: "author NOT IN (?) AND tag IN (?,?) ",
				Args:  []any{"ghi", "abc", "def"},
			},
			wantErr: nil,
		},
		// {
		// 	name:    "general",,,
		// 	// TODO: add test
		// 	root:    &query.Clause{Operator: query.COP_AND},
		// 	want:    query.CompilationArtifact{},
		// 	wantErr: nil,
		// },
	}

	q := data.NewMemQuery("compiler-test")

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, gotErr := tt.root.Compile()
			if !errors.Is(gotErr, tt.wantErr) {
				t.Fatalf("Unexpected error on Compile(): want %v got %v", tt.wantErr, gotErr)
			} else if gotErr != nil {
				return
			}

			if got.Query != tt.want.Query {
				t.Error("Got different query than wanted")
				t.Log("Got: ", got.Query)
				t.Log("Want:", tt.want.Query)
			}

			gl, wl := len(got.Args), len(tt.want.Args)
			if gl != wl {
				t.Errorf("Got %d args wanted %d", gl, wl)
			}

			for i := range min(gl, wl) {
				gA, wA := got.Args[i], tt.want.Args[i]
				if got.Args[i] != tt.want.Args[i] {
					t.Errorf("Arg[%d]: Got %v wanted %v", i, gA, wA)
				}
			}

			if !t.Failed() {
				// TODO: check if the artifact actually executes in sqlite
				if _, err := q.Execute(t.Context(), got); err != nil {
					t.Error("Failed to execute compilation artifact:", err)
				}
			}

		})
	}
}
