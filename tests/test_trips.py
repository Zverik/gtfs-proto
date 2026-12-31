import unittest
from io import BytesIO
from zipfile import ZipFile

from gtfs_proto import GtfsProto, gtfs
from gtfs_proto.packers import TripsPacker


class TripTimeTests(unittest.TestCase):
    def pack_trip(self, stop_times):
        feed = GtfsProto()
        feed.id_store[gtfs.B_SERVICES].add('S')
        trip_id = feed.id_store[gtfs.B_TRIPS].add('T')
        with ZipFile(BytesIO(), 'w') as archive:
            archive.writestr('trips.txt', 'route_id,service_id,trip_id\nR,S,T\n')
            archive.writestr('stop_times.txt',
                             'trip_id,stop_sequence,stop_id,arrival_time,departure_time\n'
                             + stop_times)
            trip, = TripsPacker(archive, feed.strings, feed.id_store, {trip_id: 1}).pack()
        return trip

    def test_midnight_arrival_before_departure(self):
        trip = self.pack_trip('T,1,A,00:00:00,00:05:00\n'
                              'T,2,B,00:10:00,00:10:00\n')
        # Five minutes at the first stop, in five-second units.
        self.assertEqual(list(trip.arrivals), [60])
        self.assertEqual(list(trip.departures), [60, 61])

    def test_missing_times(self):
        trip = self.pack_trip('T,1,A,,00:05:00\n'
                              'T,2,B,,\n'
                              'T,3,C,00:10:00,\n')
        self.assertEqual(list(trip.arrivals), [])
        self.assertEqual(list(trip.departures), [60, 0, 61])
