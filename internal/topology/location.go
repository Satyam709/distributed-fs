// Package topology describes where a node runs: its zone, region and
// geographic position. Every field is optional.
package topology

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
)

// Env vars read by both the storage and the metadata config.
const (
	EnvZone   = "DFS_ZONE"
	EnvRegion = "DFS_REGION"
	// EnvGeo is "<lat>,<lon>" in decimal degrees; see ParseGeo.
	EnvGeo = "DFS_GEO"
)

// Geo is a point on the globe in decimal degrees.
type Geo struct {
	Lat float64 `json:"lat"`
	Lon float64 `json:"lon"`
}

// Location is where a node runs. A nil Geo means the node is unplaced.
type Location struct {
	Zone   string `json:"zone"`
	Region string `json:"region"`
	Geo    *Geo   `json:"geo"`
}

// ParseGeo parses "<lat>,<lon>" in decimal degrees. Whitespace around
// either number is allowed; lat must be in [-90, 90] and lon in
// [-180, 180]. An empty string means no geo and returns nil, nil.
func ParseGeo(s string) (*Geo, error) {
	if s == "" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	if len(parts) != 2 {
		return nil, fmt.Errorf("geo %q: want \"<lat>,<lon>\"", s)
	}
	lat, err := parseDegrees(parts[0], 90)
	if err != nil {
		return nil, fmt.Errorf("geo %q: lat: %w", s, err)
	}
	lon, err := parseDegrees(parts[1], 180)
	if err != nil {
		return nil, fmt.Errorf("geo %q: lon: %w", s, err)
	}
	return &Geo{Lat: lat, Lon: lon}, nil
}

// parseDegrees parses a decimal number in [-limit, limit].
func parseDegrees(s string, limit float64) (float64, error) {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, err
	}
	if math.IsNaN(v) || v < -limit || v > limit {
		return 0, fmt.Errorf("%v is outside [-%v, %v]", v, limit, limit)
	}
	return v, nil
}

// ApplyEnv overrides each field whose DFS_* env var is set. An invalid
// DFS_GEO is an error.
func (l *Location) ApplyEnv() error {
	if v := os.Getenv(EnvZone); v != "" {
		l.Zone = v
	}
	if v := os.Getenv(EnvRegion); v != "" {
		l.Region = v
	}
	if v := os.Getenv(EnvGeo); v != "" {
		geo, err := ParseGeo(v)
		if err != nil {
			return fmt.Errorf("invalid env var %s: %w", EnvGeo, err)
		}
		l.Geo = geo
	}
	return nil
}

// ToProto returns the wire form of l. It is never nil; its Geo is nil when
// l has none.
func (l Location) ToProto() *pb_meta.Location {
	p := &pb_meta.Location{Zone: l.Zone, Region: l.Region}
	if l.Geo != nil {
		p.Geo = &pb_meta.GeoPoint{Lat: l.Geo.Lat, Lon: l.Geo.Lon}
	}
	return p
}

// FromProto converts a wire location. A nil p is the empty location.
func FromProto(p *pb_meta.Location) Location {
	l := Location{Zone: p.GetZone(), Region: p.GetRegion()}
	if g := p.GetGeo(); g != nil {
		l.Geo = &Geo{Lat: g.GetLat(), Lon: g.GetLon()}
	}
	return l
}
