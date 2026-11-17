package controller

import (
	"strings"
	"testing"
)

func TestGuessContentType(t *testing.T) {
	cases := map[string]string{
		"notes.txt": "text/plain", "report.pdf": "application/pdf", "thesis.docx": "application/vnd.openxmlformats",
		"photo.JPG": "image/jpeg", "img.png": "image/png", "clip.mp4": "video/mp4", "song.mp3": "audio/mpeg",
		"voice.wav": "audio/wav", "backup.zip": "application/zip", "logs.tar.gz": "application/gzip",
		"blob.bin": "application/octet-stream", "noext": "application/octet-stream",
	}
	for name, want := range cases {
		// clients like curl declare application/octet-stream when they don't know
		if got := guessContentType("application/octet-stream", name); !strings.HasPrefix(got, want) {
			t.Errorf("%s: got %q, want %q", name, got, want)
		}
	}
	if got := guessContentType("image/webp", "x.bin"); got != "image/webp" {
		t.Errorf("a specific declared type must win, got %q", got)
	}
}
