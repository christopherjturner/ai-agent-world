package forge

import (
	"fmt"
	"html"
	"math"
	"strings"
)

// RenderLossSVG renders a standalone dark-themed SVG line plot for training loss.
func RenderLossSVG(checkpointID string, history []float64) []byte {
	const (
		width  = 480.0
		height = 220.0
		padL   = 52.0
		padR   = 20.0
		padT   = 34.0
		padB   = 34.0
	)
	plotW := width - padL - padR
	plotH := height - padT - padB

	var b strings.Builder
	b.WriteString(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 480 220" width="480" height="220">` + "\n")
	b.WriteString(`<rect width="480" height="220" rx="8" fill="#131720"/>` + "\n")
	fmt.Fprintf(&b, `<text x="20" y="22" fill="#e6e9ef" font-family="ui-monospace,Menlo,monospace" font-size="12" font-weight="600">%s training loss</text>`+"\n", html.EscapeString(checkpointID))

	// Axes.
	fmt.Fprintf(&b, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#2a3140" stroke-width="1"/>`+"\n", padL, padT, padL, padT+plotH)
	fmt.Fprintf(&b, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#2a3140" stroke-width="1"/>`+"\n", padL, padT+plotH, padL+plotW, padT+plotH)

	if len(history) == 0 {
		b.WriteString(`<text x="240" y="118" text-anchor="middle" fill="#8b95a7" font-family="ui-monospace,Menlo,monospace" font-size="11">no loss points recorded</text>` + "\n")
		b.WriteString("</svg>\n")
		return []byte(b.String())
	}

	minLoss, maxLoss := history[0], history[0]
	for _, v := range history[1:] {
		if v < minLoss {
			minLoss = v
		}
		if v > maxLoss {
			maxLoss = v
		}
	}
	if math.Abs(maxLoss-minLoss) < 1e-6 {
		minLoss = max(0, minLoss-0.1)
		maxLoss += 0.1
	}

	// Gridlines & Y labels.
	for i := range 3 {
		frac := float64(i) / 2.0
		y := padT + plotH*frac
		val := maxLoss - (maxLoss-minLoss)*frac
		fmt.Fprintf(&b, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#1f2430" stroke-width="1"/>`+"\n", padL, y, padL+plotW, y)
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" text-anchor="end" fill="#8b95a7" font-family="ui-monospace,Menlo,monospace" font-size="10">%.3f</text>`+"\n", padL-6, y+3, val)
	}

	var pts strings.Builder
	for i, v := range history {
		var x float64
		if len(history) > 1 {
			x = padL + plotW*(float64(i)/float64(len(history)-1))
		} else {
			x = padL + plotW/2
		}
		y := padT + plotH*(1.0-(v-minLoss)/(maxLoss-minLoss))
		if i > 0 {
			pts.WriteByte(' ')
		}
		fmt.Fprintf(&pts, "%.1f,%.1f", x, y)
	}
	fmt.Fprintf(&b, `<polyline fill="none" stroke="#5fa8ff" stroke-width="2" points="%s"/>`+"\n", pts.String())

	// Highlight final point.
	last := history[len(history)-1]
	lastX := padL + plotW
	if len(history) == 1 {
		lastX = padL + plotW/2
	}
	lastY := padT + plotH*(1.0-(last-minLoss)/(maxLoss-minLoss))
	fmt.Fprintf(&b, `<circle cx="%.1f" cy="%.1f" r="3" fill="#3fb950"/>`+"\n", lastX, lastY)

	fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" fill="#8b95a7" font-family="ui-monospace,Menlo,monospace" font-size="10">step 1</text>`+"\n", padL, height-12)
	fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" text-anchor="end" fill="#8b95a7" font-family="ui-monospace,Menlo,monospace" font-size="10">step %d (final=%.3f)</text>`+"\n", padL+plotW, height-12, len(history), last)
	b.WriteString("</svg>\n")
	return []byte(b.String())
}
