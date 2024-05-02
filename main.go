package main

import (
	"strconv"

	"github.com/teslamotors/fleet-telemetry/protos"
)

func main() {
	var p protos.Payload

	for _, d := range p.Data {
		switch d.Key {
		case protos.Field_Soc:
			soc100Str := d.Value.GetStringValue()
			soc100, err := strconv.ParseFloat(soc100Str, 64)
			soc100 / 100
		case protos.Field_Location:
			loc := d.Value.GetLocationValue()
			loc.Latitude
			loc.Longitude
		case protos.Field_Odometer:
			odomStr := d.Value.GetStringValue()
			odom, err := strconv.ParseFloat(odomStr, 64)

		}
	}
}
