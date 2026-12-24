package topology

import (
	"testing"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseGeo(t *testing.T) {
	cases := []struct {
		in      string
		want    *Geo
		wantErr bool
	}{
		{in: "28.61,77.21", want: &Geo{Lat: 28.61, Lon: 77.21}},
		{in: " -33.9 , 151.2 ", want: &Geo{Lat: -33.9, Lon: 151.2}},
		{in: "90,-180", want: &Geo{Lat: 90, Lon: -180}},
		{in: "", want: nil},
		{in: "91,0", wantErr: true},
		{in: "0,181", wantErr: true},
		{in: "abc", wantErr: true},
		{in: "1", wantErr: true},
		{in: "1,2,3", wantErr: true},
		{in: "NaN,0", wantErr: true},
		{in: "0,Inf", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			got, err := ParseGeo(tc.in)
			if tc.wantErr {
				assert.Error(t, err)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestLocation_ProtoRoundTrip(t *testing.T) {
	loc := Location{Zone: "blr", Region: "in-south", Geo: &Geo{Lat: 12.5, Lon: 77.5}}
	p := loc.ToProto()
	require.NotNil(t, p)
	assert.Equal(t, "blr", p.GetZone())
	assert.Equal(t, "in-south", p.GetRegion())
	assert.InDelta(t, 12.5, p.GetGeo().GetLat(), 0)
	assert.InDelta(t, 77.5, p.GetGeo().GetLon(), 0)
	assert.Equal(t, loc, FromProto(p))

	noGeo := Location{Zone: "z"}
	assert.Nil(t, noGeo.ToProto().GetGeo())
	assert.Equal(t, noGeo, FromProto(noGeo.ToProto()))

	assert.Equal(t, Location{}, FromProto(nil))
	assert.Equal(t, Location{}, FromProto(&pb_meta.Location{}))
}
