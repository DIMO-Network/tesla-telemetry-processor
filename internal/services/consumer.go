package services

import (
	"time"

	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
)

type Processor struct {
	batcher             *Batcher
	vinMap              *VinMap
	teslaTelemetryTopic string
	waitFor             time.Duration
	logger              *zerolog.Logger
}

func NewProcessor(
	batcher *Batcher,
	vinMap *VinMap,
	teslaTelemetryTopic string,
	batcherDurationSeconds int,
	logger *zerolog.Logger) *Processor {
	return &Processor{
		batcher:             batcher,
		vinMap:              vinMap,
		teslaTelemetryTopic: teslaTelemetryTopic,
		waitFor:             time.Duration(batcherDurationSeconds) * time.Second,
		logger:              logger,
	}
}

func (p Processor) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (p Processor) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }
func (p Processor) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	markLastSent := func(offset int) {
		session.MarkOffset(p.teslaTelemetryTopic, claim.Partition(), int64(offset)+1, "")
	}

	go func() {
		for {
			select {
			case <-session.Context().Done():
				return
			case <-time.After(p.waitFor): // wait for the data to be sent and then wait another X seconds....
				offset, err := p.batcher.SendData(session.Context())
				if err != nil {
					p.logger.Err(err).Msg("failed while sending data to dis, messages not marked")
					continue
				}

				if offset > 0 {
					markLastSent(offset)
				}
			}
		}
	}()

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
			veh, err := p.vinMap.AddOrFetch(session.Context(), vin)
			if err != nil {
				p.logger.Err(err).Str("vin", vin).Msg("failed to fetch vehicle infos by vin")
				continue
			}

			select {
			case <-session.Context().Done():
				return nil
			default:
				p.batcher.Add(
					session.Context(),
					veh.vehicleTknID,
					VehMetaData{
						vehicleTknID:   veh.vehicleTknID,
						walletChildNum: veh.walletChildNum,
						synDevTknID:    veh.synDevTknID,
						data:           msg.Value,
						offset:         msg.Offset,
						partition:      msg.Partition,
					})
			}

		}
	}
}
