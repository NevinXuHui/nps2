package install

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/djylb/nps/lib/ipcountry"
)

const cityRepository = "lionsoul2014/ip2region"
const cityVersionFile = "citydata.version"

var cityCommitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

type CityUpdate struct{ Updated []string }
type cityAsset struct {
	Name    string `json:"name"`
	Size    int64  `json:"size"`
	BlobSHA string `json:"sha"`
}
type cityVersion struct {
	Commit    string `json:"commit"`
	UpdatedAt string `json:"updated_at"`
}

func GeoCityFiles(ipPath string) []GeoFile {
	v4, v6 := ipcountry.CityPaths(ipPath)
	return []GeoFile{{Name: "ip2region_v4.xdb", Path: v4}, {Name: "ip2region_v6.xdb", Path: v6}}
}
func CityDataVersion(ipPath string) string {
	data, err := os.ReadFile(filepath.Join(filepath.Dir(ipPath), cityVersionFile))
	if err != nil {
		return ""
	}
	var version cityVersion
	if json.Unmarshal(data, &version) != nil || !cityCommitPattern.MatchString(version.Commit) {
		return ""
	}
	date := strings.Split(version.UpdatedAt, "T")[0]
	return date + " / " + version.Commit[:12]
}

// UpdateCityData pins both databases to one official data commit and verifies
// Git blob digests over verified HTTPS before replacing each file atomically.
// UpdateAllGeoData refreshes both access-rule files and city databases.
func UpdateAllGeoData(ipPath, sitePath string) (*GeoUpdate, error) {
	result, err := UpdateGeoData(ipPath, sitePath)
	if err != nil {
		return result, err
	}
	cities, err := UpdateCityData(ipPath)
	if cities != nil {
		result.Updated = append(result.Updated, cities.Updated...)
	}
	return result, err
}

func UpdateCityData(ipPath string) (*CityUpdate, error) {
	return updateCityData(newHTTPClient(), ipPath, "https://api.github.com/repos/"+cityRepository, "https://raw.githubusercontent.com/"+cityRepository)
}
func updateCityData(c *httpClient, ipPath, apiBase, rawBase string) (*CityUpdate, error) {
	result := &CityUpdate{}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	get := func(url string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.verified.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return nil, fmt.Errorf("city data HTTP status %d", resp.StatusCode)
		}
		return resp, nil
	}
	decode := func(url string, value any) error {
		resp, err := get(url)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(value)
	}
	var commits []struct {
		SHA    string `json:"sha"`
		Commit struct {
			Committer struct {
				Date string `json:"date"`
			} `json:"committer"`
		} `json:"commit"`
	}
	if err := decode(apiBase+"/commits?path=data&per_page=1", &commits); err != nil {
		return result, err
	}
	if len(commits) == 0 || !cityCommitPattern.MatchString(commits[0].SHA) {
		return result, fmt.Errorf("invalid city data commit")
	}
	commit := commits[0].SHA
	var assets []cityAsset
	if err := decode(apiBase+"/contents/data?ref="+commit, &assets); err != nil {
		return result, err
	}
	byName := map[string]cityAsset{}
	for _, asset := range assets {
		byName[asset.Name] = asset
	}
	for i, file := range GeoCityFiles(ipPath) {
		asset, ok := byName[file.Name]
		if !ok || asset.Size <= 0 || asset.Size > 64<<20 || !cityCommitPattern.MatchString(asset.BlobSHA) {
			return result, fmt.Errorf("invalid city asset %s", file.Name)
		}
		if digest, err := cityBlobSHA(file.Path, asset.Size); err == nil && digest == asset.BlobSHA {
			continue
		}
		if err := os.MkdirAll(filepath.Dir(file.Path), 0755); err != nil {
			return result, err
		}
		if err := func() error {
			resp, err := get(rawBase + "/" + commit + "/data/" + file.Name)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			tmp := file.Path + ".download"
			defer os.Remove(tmp)
			out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
			if err != nil {
				return err
			}
			hash := sha1.New()
			fmt.Fprintf(hash, "blob %d%c", asset.Size, 0)
			n, copyErr := io.Copy(io.MultiWriter(out, hash), io.LimitReader(resp.Body, (64<<20)+1))
			closeErr := out.Close()
			if copyErr != nil {
				return copyErr
			}
			if closeErr != nil {
				return closeErr
			}
			if n != asset.Size || hex.EncodeToString(hash.Sum(nil)) != asset.BlobSHA {
				return fmt.Errorf("city data integrity check failed: %s", file.Name)
			}
			data, err := os.ReadFile(tmp)
			if err != nil {
				return err
			}
			if err = ipcountry.ValidateCityData(data, i == 1); err != nil {
				return err
			}
			return os.Rename(tmp, file.Path)
		}(); err != nil {
			return result, err
		}
		result.Updated = append(result.Updated, file.Path)
	}
	version := cityVersion{Commit: commit, UpdatedAt: commits[0].Commit.Committer.Date}
	data, err := json.Marshal(version)
	if err != nil {
		return result, err
	}
	path := filepath.Join(filepath.Dir(ipPath), cityVersionFile)
	tmp := path + ".download"
	defer os.Remove(tmp)
	if err = os.WriteFile(tmp, append(data, '\n'), 0644); err != nil {
		return result, err
	}
	return result, os.Rename(tmp, path)
}
func cityBlobSHA(path string, size int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() != size {
		return "", fmt.Errorf("city database size mismatch")
	}
	hash := sha1.New()
	fmt.Fprintf(hash, "blob %d%c", size, 0)
	if _, err = io.Copy(hash, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
