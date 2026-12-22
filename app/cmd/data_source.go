package cmd

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v3"

	commonnet "github.com/longhorn/go-common-libs/net"

	"github.com/longhorn/backing-image-manager/pkg/datasource"
	"github.com/longhorn/backing-image-manager/pkg/sync"
	"github.com/longhorn/backing-image-manager/pkg/types"
	"github.com/longhorn/backing-image-manager/pkg/util"
)

func DataSourceCmd() *cli.Command {
	return &cli.Command{
		Name: "data-source",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  "listen",
				Value: "localhost:" + strconv.Itoa(types.DefaultDataSourceServerPort),
				Usage: "Specify the data source server endpoint to listen on host:port. Defaults to localhost:8000",
			},
			&cli.StringFlag{
				Name:  "sync-listen",
				Value: "localhost:" + strconv.Itoa(types.DefaultSyncServerPort),
				Usage: "Specify the sync server endpoint to listen on host:port. Defaults to localhost:8001",
			},
			&cli.StringFlag{
				Name:  "ip-family",
				Value: string(commonnet.IPFamilyUnspecified),
				Usage: "IP family for internal transfer addresses (empty, ipv4, or ipv6)",
			},
			&cli.StringFlag{
				Name:  "name",
				Usage: "The name of the backing image",
			},
			&cli.StringFlag{
				Name:  "uuid",
				Usage: "The uuid of the backing image",
			},
			&cli.StringFlag{
				Name:  "source-type",
				Usage: "There are 3 ways to prepare a backing image file data: download, upload and export-from-volume",
			},
			&cli.StringSliceFlag{
				Name:  "parameters",
				Usage: "Parameters for backing image of different source type.",
			},
			&cli.StringFlag{
				Name:  "checksum",
				Value: "",
				Usage: "The SHA512 checksum of the backing images",
			},
			&cli.StringSliceFlag{
				Name:  "credential",
				Usage: "Credential for restoring backing image from backup store.",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			if err := dataSource(c); err != nil {
				logrus.WithError(err).Fatalf("Error running data-source command")
			}
			return nil
		},
	}
}

func dataSource(c *cli.Command) error {
	logrus.SetLevel(logrus.DebugLevel)

	ipFamily, err := commonnet.ParseIPFamily(c.String("ip-family"))
	if err != nil {
		return errors.Wrap(err, "invalid --ip-family")
	}

	listen := c.String("listen")
	syncListen := c.String("sync-listen")
	name := c.String("name")
	uuid := c.String("uuid")
	sourceType := c.String("source-type")
	checksum := c.String("checksum")
	parameters, err := parseSliceToMap(c.StringSlice("parameters"))
	if err != nil {
		return err
	}

	credential, err := parseSliceToMap(c.StringSlice("credential"))
	if err != nil {
		return err
	}

	return datasource.NewServer(context.Background(), listen, syncListen, ipFamily, checksum, sourceType, name, uuid, types.DiskPathInContainer, parameters, credential, &sync.HTTPHandler{}, util.GetIPForPod)
}

func parseSliceToMap(sli []string) (map[string]string, error) {
	res := map[string]string{}
	for i, s := range sli {
		// backupURL parameter could be:
		// backup-url=s3://backupbucket@us-east-1/?backingImage=parrot
		kvPair := strings.SplitN(s, "=", 2)
		if len(kvPair) != 2 {
			// Do not echo the item: it may hold a credential value.
			return nil, fmt.Errorf("invalid slice input at index %d due to the missing key-value separator '='", i)
		}
		if kvPair[0] == "" {
			return nil, fmt.Errorf("invalid slice input %v due to the empty key", kvPair)
		}
		res[kvPair[0]] = kvPair[1]
	}
	return res, nil
}
