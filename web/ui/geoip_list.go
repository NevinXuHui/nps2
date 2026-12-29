package ui

import (
	"strings"

	"github.com/djylb/nps/lib/acl"
	"github.com/djylb/nps/lib/textutil"
	"golang.org/x/text/language"
	"golang.org/x/text/language/display"
)

type geoIPOption struct {
	Rule, Label string
	Selected    bool
}

type geoIPListField struct {
	Name, Text string
	Rows       int
	Options    []geoIPOption
	Cities     []geoIPOption
}

func geoIPList(name string, value any, rows int) geoIPListField {
	text, _ := value.(string)
	field := geoIPListField{Name: name, Text: text, Rows: rows}
	codes, _ := acl.GeoIPCodes()

	options := make(map[string]int, len(codes))
	zh, en := display.Regions(language.SimplifiedChinese), display.Regions(language.English)
	for _, code := range codes {
		if len(code) != 2 {
			continue
		}
		region, err := language.ParseRegion(code)
		if err != nil || !region.IsCountry() {
			continue
		}
		rule := "geoip:" + strings.ToLower(code)
		options[rule] = len(field.Options)
		field.Options = append(field.Options, geoIPOption{
			Rule: rule, Label: zh.Name(region) + " / " + en.Name(region) + " (" + code + ")",
		})
	}

	var remaining []string
	selectedCities := make(map[string]bool)
	for _, line := range textutil.SplitLines(text) {
		rule := strings.TrimSpace(line)
		if i, ok := options[strings.ToLower(rule)]; ok {
			field.Options[i].Selected = true
		} else if label, ok := acl.CityRuleLabel(rule); ok {
			if !selectedCities[rule] {
				selectedCities[rule] = true
				field.Cities = append(field.Cities, geoIPOption{Rule: rule, Label: label, Selected: true})
			}
		} else {
			remaining = append(remaining, line)
		}
	}
	field.Text = strings.Join(remaining, "\n")
	return field
}

const geoIPListTemplate = `{{define "geoip-list"}}
{{if .Options}}
<label for="{{.Name}}-countries" class="m-b-xs" langtag="word-geoip-picker">国家和地区</label>
<select id="{{.Name}}-countries" class="form-control selectpicker" multiple data-live-search="true" data-width="100%" data-selected-text-format="count > 3" data-geoip-for="{{.Name}}">
    {{range .Options}}<option value="{{.Rule}}"{{if .Selected}} selected{{end}}>{{.Label}}</option>{{end}}
</select>
{{else}}
<p class="help-block" langtag="info-geoip-picker-unavailable">国家和地区选项不可用，请检查 GeoIP 数据。</p>
{{end}}
<div class="mt-2" data-city-picker>
    <label for="{{.Name}}-city-search" class="m-b-xs" langtag="word-city-picker">搜索并选择城市</label>
    <input id="{{.Name}}-city-search" type="search" class="form-control" autocomplete="off" maxlength="80" data-city-search langtag="info-city-picker-search" placeholder="城市或省份（如杭州）">
    <div role="status" class="text-muted small">
        <span hidden data-city-status="loading" langtag="info-city-picker-loading">正在搜索城市…</span>
        <span hidden data-city-status="empty" langtag="info-city-picker-empty">没有找到匹配的城市</span>
        <span hidden data-city-status="error" langtag="info-city-picker-error">城市搜索不可用，请检查 Geo 数据或重试</span>
    </div>
    <div class="list-group mb-2 overflow-auto" style="max-height: 12rem" data-city-results hidden></div>
    <span hidden data-city-remove-label langtag="info-city-picker-remove">移除城市</span>
    <select multiple hidden data-geoip-for="{{.Name}}" data-city-values>
        {{range .Cities}}<option value="{{.Rule}}" selected>{{.Label}}</option>{{end}}
    </select>
    <div class="d-flex flex-wrap" data-city-selected></div>
</div>
<textarea class="form-control m-t-xs" langtag="info-suchasaclrules" name="{{.Name}}" aria-label="{{.Name}}" placeholder="" rows="{{.Rows}}">{{.Text}}</textarea>
{{end}}`
