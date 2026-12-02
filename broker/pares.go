package broker

import (
	"encoding/json"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/FelipeBritoLC/middleware-pubsub/protocolo"
)

func (b *Broker) parTemInscritos(par, topico string) bool {
	b.muPares.Lock()
	defer b.muPares.Unlock()
	topicos, conhecido := b.interesses[par]
	if !conhecido {
		return true
	}
	return topicos[topico]
}

func (b *Broker) sincronizarPeriodicamente() {
	for {
		b.atualizarInteresses()
		time.Sleep(b.cfg.IntervaloSync)
	}
}

func (b *Broker) atualizarInteresses() {
	b.muSync.Lock()
	defer b.muSync.Unlock()

	var wg sync.WaitGroup
	for _, par := range b.cfg.Pares {
		wg.Add(1)
		go func(par string) {
			defer wg.Done()
			topicos, err := b.consultarTopicos(par)
			b.muPares.Lock()
			defer b.muPares.Unlock()
			if err != nil {
				delete(b.interesses, par)
				return
			}
			conjunto := make(map[string]bool)
			for _, t := range topicos {
				conjunto[t] = true
			}
			b.interesses[par] = conjunto
		}(par)
	}
	wg.Wait()
}

func (b *Broker) avisarPares() {
	var wg sync.WaitGroup
	for _, par := range b.cfg.Pares {
		wg.Add(1)
		go func(par string) {
			defer wg.Done()
			b.pedirAoPar(par, protocolo.Mensagem{Tipo: protocolo.Sincronizar})
		}(par)
	}
	wg.Wait()
}

func (b *Broker) consultarTopicos(par string) ([]string, error) {
	resp, err := b.pedirAoPar(par, protocolo.Mensagem{Tipo: protocolo.ListarTopicos})
	if err != nil {
		return nil, err
	}
	return resp.Topicos, nil
}

func (b *Broker) pedirAoPar(par string, m protocolo.Mensagem) (protocolo.Mensagem, error) {
	conn, err := net.DialTimeout("tcp", par, time.Second)
	if err != nil {
		return protocolo.Mensagem{}, errParIndisponivel
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(b.cfg.TimeoutPar))

	if err := json.NewEncoder(conn).Encode(m); err != nil {
		return protocolo.Mensagem{}, err
	}
	var resp protocolo.Mensagem
	if err := json.NewDecoder(conn).Decode(&resp); err != nil {
		return protocolo.Mensagem{}, err
	}
	if resp.Tipo != protocolo.Ok {
		return protocolo.Mensagem{}, errors.New(resp.Erro)
	}
	return resp, nil
}
