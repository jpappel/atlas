package index

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

type DocFilter interface {
	String() string
	Filter(InfoPath, io.ReadSeeker) bool
}

const FilterHelp string = `
YAMLHeader                                      - reject files without YAML header
PdfMagic                                        - reject files withotu the PDF magic number
Ext,Extension_<ext>                             - accept files ending with <ext>
MaxSize,MaxFilesize_<size>                      - accept files of at most <size> bytes
ExcludeName,ExcludeFilename_<name1>,...,<nameN> - reject files with names in list
IncludeName,IncludeFilename_<name1>,...,<nameN> - accept files with names in list
ExcludeParent_<dir>                             - reject files if <dir> is a parent directory
IncludeRegex_<pattern>                          - accept files whose path matches <pattern>
ExcludeRegex_<pattern>                          - reject files whose path matches <pattern>`

// Always true
type TrueFilter struct{}

func (f TrueFilter) String() string                          { return "True Filter" }
func (f TrueFilter) Filter(_ InfoPath, _ io.ReadSeeker) bool { return true }

// Always false
type FalseFilter struct{}

func (f FalseFilter) String() string                          { return "False Filter" }
func (f FalseFilter) Filter(_ InfoPath, _ io.ReadSeeker) bool { return false }

func ParseFilter(s string) (DocFilter, error) {
	name, param, found := strings.Cut(s, "_")

	// paramless filters
	switch name {
	case "YAMLHeader":
		return YamlHeaderFilter{}, nil
	case "PdfMagic":
		return MagicNumberFilter{[]byte{0x25, 0x50, 0x44, 0x46, 0x2D}}, nil
	}

	if !found {
		return FalseFilter{}, fmt.Errorf("Expected parameter with filter %s", name)
	}

	switch name {
	case "Ext", "Extension":
		return ExtensionFilter{param}, nil
	case "MaxSize", "MaxFilesize":
		size, err := strconv.ParseInt(param, 10, 64)
		if err != nil {
			return FalseFilter{}, err
		}
		return MaxFilesizeFilter{size}, nil
	case "ExcludeName", "ExcludeFilename":
		return ExcludeFilenameFilter{strings.Split(param, ",")}, nil
	case "IncludeName", "IncludeFilename":
		return IncludeFilenameFilter{strings.Split(param, ",")}, nil
	case "ExcludeParent":
		return ExcludeParentFilter{param}, nil
	case "IncludeRegex":
		filter, err := NewIncludeRegexFilter(param)
		if err != nil {
			return FalseFilter{}, err
		}
		return filter, nil
	case "ExcludeRegex":
		filter, err := NewIncludeRegexFilter(param)
		if err != nil {
			return FalseFilter{}, err
		}
		return filter, nil
	default:
		return TrueFilter{}, fmt.Errorf("Unrecognized filter %s, see FILTERS", s)
	}
}

// Allow files ending in .{ext}
type ExtensionFilter struct {
	Ext string
}

func (filter ExtensionFilter) Filter(ip InfoPath, _ io.ReadSeeker) bool {
	return filepath.Ext(ip.Path) == filter.Ext
}
func (filter ExtensionFilter) String() string {
	return filter.Ext + " Filter"
}

type MaxFilesizeFilter struct {
	MaxSize int64
}

func (filter MaxFilesizeFilter) Filter(ip InfoPath, _ io.ReadSeeker) bool {
	return ip.Info.Size() <= filter.MaxSize
}

func (filter MaxFilesizeFilter) String() string {
	return fmt.Sprintf("Max Size Filter %d", filter.MaxSize)
}

type ExcludeFilenameFilter struct {
	Excluded []string
}

func (filter ExcludeFilenameFilter) String() string {
	return fmt.Sprintf("Exlcuded Filename Filter: %v", filter.Excluded)
}

func (filter ExcludeFilenameFilter) Filter(ip InfoPath, _ io.ReadSeeker) bool {
	filename := filepath.Base(ip.Path)
	return !slices.Contains(filter.Excluded, filename)
}

type IncludeFilenameFilter struct {
	Included []string
}

func (filter IncludeFilenameFilter) String() string {
	return fmt.Sprintf("Included Filename Filter: %v", filter.Included)
}

func (filter IncludeFilenameFilter) Filter(ip InfoPath, _ io.ReadSeeker) bool {
	filename := filepath.Base(ip.Path)
	return slices.Contains(filter.Included, filename)
}

// exclude files if it has a specific parent
type ExcludeParentFilter struct {
	Parent string
}

func (filter ExcludeParentFilter) String() string {
	return "Exclude Parent Directory Filter: " + filter.Parent
}

func (filter ExcludeParentFilter) Filter(ip InfoPath, _ io.ReadSeeker) bool {
	return !slices.Contains(strings.Split(ip.Path, string(os.PathSeparator)), filter.Parent)
}

type IncludeRegexFilter struct {
	pattern string
	re      *regexp.Regexp
}

func NewIncludeRegexFilter(pattern string) (IncludeRegexFilter, error) {
	filter := IncludeRegexFilter{pattern: pattern}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return filter, fmt.Errorf("Cannot compile regex: %v", err)
	}
	filter.re = re

	return filter, nil
}

func (filter IncludeRegexFilter) String() string {
	return "Included Regex Filter: " + filter.pattern
}

func (filter IncludeRegexFilter) Filter(ip InfoPath, _ io.ReadSeeker) bool {
	return filter.re.MatchString(ip.Path)
}

type ExcludeRegexFilter struct {
	pattern string
	re      *regexp.Regexp
}

func NewExcludeRegexFilter(pattern string) (ExcludeRegexFilter, error) {
	filter := ExcludeRegexFilter{pattern: pattern}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return filter, fmt.Errorf("Cannot compile regex: %v", err)
	}
	filter.re = re

	return filter, nil
}

func (filter ExcludeRegexFilter) String() string {
	return "Excluded Regex Filter: " + filter.pattern
}

func (filter ExcludeRegexFilter) Filter(ip InfoPath, _ io.ReadSeeker) bool {
	return !filter.re.MatchString(ip.Path)
}

type YamlHeaderFilter struct{}

func (filter YamlHeaderFilter) String() string {
	return "YAML Header Filter"
}

func (filter YamlHeaderFilter) Filter(_ InfoPath, rs io.ReadSeeker) bool {
	return YamlHeaderPos(rs) > 0
}

// Position of the end of a yaml header, negative
func YamlHeaderPos(r io.ReadSeeker) int64 {
	const bufSize = 4096
	buf := make([]byte, bufSize)

	carry := make([]byte, 4)
	cmp := make([]byte, 4)
	n, err := r.Read(carry)
	if err != nil || n < 4 || string(carry) != "---\n" {
		return -1
	}

	pos := int64(3)
	headerFound := false
	readMore := true
	for readMore {
		buf = buf[:bufSize]
		n, err := r.Read(buf)
		if err == io.EOF {
			readMore = false
		} else if err != nil {
			return -1
		}
		buf = buf[:n]

		// PERF: the carry doesn't need to be checked on the first loop iteration
		for i := range min(4, n) {
			pos++
			b := carry[i]
			for j := range 4 {
				if i+j < 4 {
					cmp[j] = carry[i+j]
				} else {
					cmp[j] = buf[(i+j)%4]
				}
			}
			if b == '\n' && string(cmp) == "\n---\n" {
				headerFound = true
				readMore = false
				break
			}
		}
		for i := range n - 4 {
			pos++
			b := buf[i]
			if b == '\n' && string(buf[i:i+5]) == "\n---\n" {
				headerFound = true
				readMore = false
				break
			}
		}

		if readMore {
			for i := range 4 {
				carry[i] = buf[n-4+i]
			}
		}
	}

	if headerFound {
		return pos
	} else {
		return -1
	}
}

// Allow files which start with magicNum
type MagicNumberFilter struct {
	MagicNum []byte
}

func (filter MagicNumberFilter) String() string {
	return fmt.Sprintf("MagicNumber (hex): %x", filter.MagicNum)
}

func (filter MagicNumberFilter) Filter(_ InfoPath, rs io.ReadSeeker) bool {
	buf := make([]byte, len(filter.MagicNum))
	_, err := rs.Read(buf)
	return (err == io.EOF || err == nil) && bytes.Equal(filter.MagicNum, buf)
}

func DefaultFilters() []DocFilter {
	return []DocFilter{
		ExtensionFilter{".md"},
		MaxFilesizeFilter{200 * 1024}, // 200kb
		ExcludeParentFilter{"templates"},
		YamlHeaderFilter{},
	}
}

func DefaultPdfFilters() []DocFilter {
	return []DocFilter{
		ExtensionFilter{".pdf"},
		MagicNumberFilter{[]byte{0x25, 0x50, 0x44, 0x46, 0x2D}},
		MaxFilesizeFilter{100 * 1024 * 1024}, // 100 mb (quite large)
	}
}
