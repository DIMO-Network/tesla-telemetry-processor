package services

import (
	"context"
	"time"

	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
)

type Processor struct {
	pipe    chan VehicleData
	batcher *BatchStore
	logger  *zerolog.Logger
	vinMap  *VinMap
}

func NewProcessor(
	pipe chan VehicleData,
	batcher *BatchStore,
	vinMap *VinMap,
	logger *zerolog.Logger) *Processor {
	return &Processor{
		pipe:    pipe,
		batcher: batcher,
		vinMap:  vinMap,
		logger:  logger,
	}
}

type VehicleInfos struct {
	vehicleTknID   uint64
	walletChildNum uint64
	synDevTknID    uint64
}

type VehicleData struct {
	vehicleTknID   uint64
	walletChildNum uint64
	synDevTknID    uint64
	data           []byte
}

type teslaData struct {
	Payloads       [][]byte `json:"payloads"`
	walletChildNum uint64   `json:"-"`
}

func (p *Processor) Batcher(ctx context.Context, waitFor time.Duration) error {
	ticker := time.NewTicker(waitFor)
	for {
		select {
		case <-ctx.Done():
			p.logger.Warn().Msg("context cancelled")
			return nil
		case <-ticker.C:
			p.batcher.SendData(ctx)
			p.batcher.Reset()
		case payload := <-p.pipe:
			p.batcher.Add(payload.vehicleTknID, payload)
		}
	}
}

func (p Processor) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (p Processor) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }
func (p Processor) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case <-session.Context().Done():
			return nil
		case msg, ok := <-claim.Messages():
			if !ok {
				p.logger.Info().Msg("message channel closed")
				return nil
			}

			vin := string(msg.Key)
			if len(vin) != 17 {
				p.logger.Warn().Str("vin", vin).Msg("invalid vin length. skipping.")
				continue
			}
			p.logger.Debug().Msgf("recieved data from vin: %s", vin)
			vehInfos, err := p.vinMap.AddOrFetch(session.Context(), vin)
			if err != nil {
				p.logger.Err(err).Str("vin", vin).Msg("failed to fetch vehicle infos by vin")
				continue
			}

			for _, veh := range vehInfos {
				select {
				case <-session.Context().Done():
					return nil
				case p.pipe <- VehicleData{
					vehicleTknID:   veh.vehicleTknID,
					walletChildNum: veh.walletChildNum,
					synDevTknID:    veh.synDevTknID,
					data:           msg.Value,
				}:
					// vehicle data sent to batcher
				}
			}

			session.MarkMessage(msg, "")
			// TODO(ae): mark messages once batches have gone out
		}
	}
}
