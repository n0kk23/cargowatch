package service

type Page[T, K any] struct {
	Items []T
	Next  *K
}

// PageFrom uses the extra row requested by the service to detect another page.
func PageFrom[T, K any](records []T, limit int, key func(T) K) Page[T, K] {
	if records == nil {
		records = []T{}
	}

	page := Page[T, K]{Items: records}
	if limit > 0 && len(records) > limit {
		page.Items = records[:limit]
		next := key(page.Items[limit-1])
		page.Next = &next
	}
	return page
}
