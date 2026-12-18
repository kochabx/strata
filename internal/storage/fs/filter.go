package fs

import (
	"path/filepath"
	"regexp"
	"slices"
	"sync"

	"github.com/kochabx/kit/log"
)

// IgnoreFilter 处理文件/目录忽略模式的过滤器
type IgnoreFilter struct {
	patterns    []string
	extensions  []string
	regexps     []*regexp.Regexp
	regexpsOnce sync.Once
}

// NewIgnoreFilter 创建新的忽略过滤器
func NewIgnoreFilter(patterns []string, extensions []string) *IgnoreFilter {
	return &IgnoreFilter{
		patterns:   patterns,
		extensions: extensions,
	}
}

// initRegexps 延迟编译正则表达式
func (f *IgnoreFilter) initRegexps() {
	f.regexpsOnce.Do(func() {
		var regexps []*regexp.Regexp
		for _, pattern := range f.patterns {
			if compiled, err := regexp.Compile(pattern); err != nil {
				log.Error("Failed to compile ignore pattern",
					"error", err,
					"pattern", pattern,
				)
			} else {
				regexps = append(regexps, compiled)
			}
		}
		f.regexps = regexps
	})
}

// ShouldIgnore 检查路径是否应该被忽略
func (f *IgnoreFilter) ShouldIgnore(path string) bool {
	// 确保正则表达式已初始化
	f.initRegexps()

	ext := filepath.Ext(path)
	if slices.Contains(f.extensions, ext) {
		log.Debug("Path ignored by extension",
			"path", path,
			"extension", ext,
		)
		return true
	}

	for _, regex := range f.regexps {
		if regex.MatchString(path) {
			log.Debug("Path ignored by pattern",
				"path", path,
				"pattern", regex.String(),
			)
			return true
		}
	}

	return false
}
