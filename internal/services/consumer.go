package services

import (
	"time"

	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
)

type Processor struct {
	batcher *Batcher
	logger  *zerolog.Logger
	vinMap  *VinMap
}

func NewProcessor(
	batcher *Batcher,
	vinMap *VinMap,
	logger *zerolog.Logger) *Processor {
	return &Processor{
		batcher: batcher,
		vinMap:  vinMap,
		logger:  logger,
	}
}

type ceData struct {
	Payloads       [][]byte    `json:"payloads"`
	MarkMessages   []func()    `json:"-"`
	walletChildNum uint64      `json:"-"`
	batchTimer     *time.Timer `json:"-"`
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
				default:
					p.batcher.Add(
						session.Context(),
						veh.vehicleTknID,
						VehMetaData{
							vehicleTknID:   veh.vehicleTknID,
							walletChildNum: veh.walletChildNum,
							synDevTknID:    veh.synDevTknID,
							data:           msg.Value,
							markMessage: func() {
								session.MarkMessage(msg, "")
							},
						})
				}
			}

		}
	}
}
