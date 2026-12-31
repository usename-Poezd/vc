package audio

const slotCount = 5

type layout [slotCount]string

// assign selects the first five distinct non-self candidates, retaining their
// current slots. Losing rank within the selected set never moves an audio track.
func (l *layout) assign(top []string, self string) bool {
	var selected [slotCount]string
	n := 0
	for _, user := range top {
		if user == "" || user == self {
			continue
		}
		duplicate := false
		for _, old := range selected[:n] {
			if user == old {
				duplicate = true
				break
			}
		}
		if !duplicate {
			selected[n] = user
			n++
			if n == slotCount {
				break
			}
		}
	}
	var next layout
	for i, old := range l {
		if old == "" {
			continue
		}
		for j, user := range selected[:n] {
			if user == old {
				next[i] = old
				selected[j] = ""
				break
			}
		}
	}
	for _, user := range selected[:n] {
		if user != "" {
			for i := range next {
				if next[i] == "" {
					next[i] = user
					break
				}
			}
		}
	}
	changed := next != *l
	*l = next
	return changed
}
