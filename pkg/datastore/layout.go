package datastore

// ContentLayout identifies the physical content representation of a file.
type ContentLayout string

const (
	ContentLayoutSingle ContentLayout = "single"
)

func NormalizeContentLayout(layout ContentLayout) ContentLayout {
	return ContentLayoutSingle
}
