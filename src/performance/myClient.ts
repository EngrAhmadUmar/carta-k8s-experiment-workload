import { CARTA } from "../../protobuf/build/index";
import {MessageController, ConnectionStatus} from "./MessageController";
import { take } from 'rxjs/operators';

function checkConnection() {
    const msgController = MessageController.Instance;
    test("check connection", () => {
        expect(msgController.connectionStatus).toBe(ConnectionStatus.ACTIVE)
    })
}

function Stream(cartaType: any, InputNum?: number, msgController?: MessageController) {
    return new Promise<any>((resolve,reject) => {
        const controller = msgController || MessageController.Instance;
        let _count = 0;
        switch(cartaType){
            case CARTA.RegionHistogramData:
                let RegionHistogramData: CARTA.RegionHistogramData[] = [];
                let resRegionHistogramData = controller.histogramStream.pipe(take(InputNum));
                resRegionHistogramData.subscribe(data => {
                    RegionHistogramData.push(data);
                    _count++;
                    if (_count === InputNum){
                        resolve(RegionHistogramData);
                    }
                });
                break;
            case CARTA.SpatialProfileData:
                let SpatialProfileData: CARTA.SpatialProfileData[] = [];
                let resSpatialProfileData = controller.spatialProfileStream.pipe(take(InputNum));
                resSpatialProfileData.subscribe(data => {
                    SpatialProfileData.push(data);
                    _count++;
                    if (_count === InputNum){
                        resolve(SpatialProfileData);
                    }
                });
                break;
            case CARTA.RasterTileData:
                let ack: any[] = [];
                let syncCount = 0;
                let tileCount = 0;
                let hasEndSync = false;
                let syncComplete = false;
                let tilesComplete = false;
                
                const checkResolve = () => {
                    // Resolve when we have endSync and all expected messages are received
                    if (hasEndSync && syncCount >= 2 && tileCount >= (InputNum - 2)) {
                        resolve(ack);
                    }
                };
                
                // Wait for sync messages (start and end sync)
                controller.rasterSyncStream.pipe(take(2)).subscribe({
                    next: (data) => {
                        syncCount++;
                        ack.push(data);
                        if (data.endSync) {
                            hasEndSync = true;
                        }
                        checkResolve();
                    },
                    complete: () => {
                        syncComplete = true;
                        // If we have endSync and tiles, resolve even if counts don't match exactly
                        if (hasEndSync && tilesComplete) {
                            resolve(ack);
                        }
                    }
                });
                
                // Wait for tile messages
                controller.rasterTileStream.pipe(take(InputNum - 2)).subscribe({
                    next: (data) => {
                        tileCount++;
                        ack.push(data);
                        checkResolve();
                    },
                    complete: () => {
                        tilesComplete = true;
                        // If we have endSync and syncs, resolve even if counts don't match exactly
                        if (hasEndSync && syncComplete) {
                            resolve(ack);
                        }
                    }
                });
                break;
            case CARTA.MomentProgress:
                let MomentProgressData: any[] = [];
                let resMomentProgressData = controller.momentProgressStream.pipe(take(InputNum));
                resMomentProgressData.subscribe({
                    next: (data) => {
                        MomentProgressData.push(data);
                        _count++;
                        if (_count === InputNum) {
                            resolve(MomentProgressData);
                        }
                    },
                    complete: () => {
                        // If stream completes before getting enough messages, resolve with what we have
                        // This prevents hanging if backend sends fewer messages than expected
                        if (_count > 0) {
                            resolve(MomentProgressData);
                        } else {
                            reject(new Error(`MomentProgress stream completed without any messages (expected ${InputNum})`));
                        }
                    },
                    error: (err) => {
                        reject(err);
                    }
                });
                break;
            case CARTA.ErrorData:
                let ErrorData: CARTA.IErrorData[] = [];
                let resErrorData = controller.errorStream.pipe(take(InputNum));
                resErrorData.subscribe(data => {
                    ErrorData.push(data);
                    _count++;
                    if (_count === InputNum) {
                        resolve(ErrorData);
                    }
                });
                break;
            case CARTA.ContourImageData:
                let ContourImageData : CARTA.ContourImageData[] = [];
                let resContourImageData = controller.contourStream.pipe(take(InputNum));
                resContourImageData.subscribe(data => {
                    ContourImageData.push(data);
                    _count++;
                    if (_count === InputNum) {
                        resolve(ContourImageData);
                    }
                })
                break;
            case CARTA.ErrorData:
                let ErrorStreamData : CARTA.ErrorData[] = [];
                let resErrorStreamData = controller.errorStream.pipe(take(InputNum));
                resErrorStreamData.subscribe(data => {
                    ErrorStreamData.push(data);
                    _count++;
                    if (_count === InputNum) {
                        resolve(ErrorStreamData);
                    }
                })
                break;
            case CARTA.RegionStatsData:
                let RegionStatsData : CARTA.RegionStatsData[] = [];
                let resRegionStatsData = controller.statsStream.pipe(take(InputNum));
                resRegionStatsData.subscribe(data => {
                    RegionStatsData.push(data);
                    _count++;
                    if (_count === InputNum) {
                        resolve(RegionStatsData);
                    }
                })
                break;
            case CARTA.SpectralProfileData:
                let SpectralProfileData : any[] = [];
                let resSpectralProfileData = controller.spectralProfileStream.subscribe({
                    next: (data) => {
                        SpectralProfileData.push(data);
                        if (data.progress === 1) {
                            resolve(SpectralProfileData)
                        }
                    }
                })
                break;
            case CARTA.CatalogFilterResponse:
                let catalogStream : any [] = [];
                let resCatalogStream = controller.catalogStream.pipe(take(InputNum));
                resCatalogStream.subscribe(data => {
                    catalogStream.push(data);
                    _count++;
                    if (_count === InputNum) {
                        resolve(catalogStream);
                    }
                })
                break;
            case CARTA.PvPreviewData:
                let pvPreviewStream : any [] = [];
                let resPvPreviewStream = controller.pvPreviewStream.pipe(take(InputNum));
                resPvPreviewStream.subscribe(data => {
                    pvPreviewStream.push(data);
                    _count++;
                    if (_count === InputNum) {
                        resolve(pvPreviewStream);
                    }
                })
                break;       
        }
    })
}


export { checkConnection , Stream };
