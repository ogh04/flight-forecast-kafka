import json
from kafka import KafkaConsumer
from datetime import datetime
import sys

class FlightConsumer:
    def __init__(self, name="Consumer1"):
        self.name = name
        self.consumer = KafkaConsumer(
            'flights.raw',
            bootstrap_servers="localhost:9092",
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id="flight-consumer-group",
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        self.flight_count = 0
        self.stats = {
            'countries': {},
            'callsigns': {},
            'total_altitude': 0,
            'total_speed': 0
        }
        
    def update_stats(self, flight):
        """تحديث الإحصائيات"""
        # إحصائيات الدول
        country = flight.get('origin_country', 'Unknown')
        self.stats['countries'][country] = self.stats['countries'].get(country, 0) + 1
        
        # إحصائيات الرحلات
        callsign = flight.get('callsign', 'Unknown')
        self.stats['callsigns'][callsign] = self.stats['callsigns'].get(callsign, 0) + 1
        
        # إحصائيات الارتفاع والسرعة
        self.stats['total_altitude'] += flight.get('altitude', 0)
        self.stats['total_speed'] += flight.get('velocity', 0)
    
    def print_stats(self):
        """طباعة إحصائيات"""
        if self.flight_count == 0:
            return
        
        print("\n" + "="*60)
        print("📊 STATISTICS")
        print("="*60)
        print(f"Total flights received: {self.flight_count}")
        print(f"Average altitude: {self.stats['total_altitude']/self.flight_count:.0f}m")
        print(f"Average speed: {self.stats['total_speed']/self.flight_count:.0f}km/h")
        
        # أكثر دولة ظهوراً
        if self.stats['countries']:
            top_country = max(self.stats['countries'], key=self.stats['countries'].get)
            print(f"Most frequent country: {top_country} ({self.stats['countries'][top_country]} flights)")
        
        # أكثر رحلة ظهوراً
        if self.stats['callsigns']:
            top_flight = max(self.stats['callsigns'], key=self.stats['callsigns'].get)
            print(f"Most frequent flight: {top_flight} ({self.stats['callsigns'][top_flight]} times)")
        print("="*60 + "\n")
        
    def run(self):
        """تشغيل المستهلك"""
        print("="*60)
        print(f"🖥️ {self.name} started - Waiting for flights...")
        print("="*60 + "\n")
        
        try:
            for message in self.consumer:
                flight = message.value
                self.flight_count += 1
                self.update_stats(flight)
                
                # طباعة معلومات الرحلة
                print(f"[{self.name}] ✈️ Flight #{self.flight_count}:")
                print(f"   📍 Callsign: {flight.get('callsign', 'Unknown')}")
                print(f"   🌍 Country: {flight.get('origin_country', 'Unknown')}")
                print(f"   📌 Position: ({flight.get('latitude', 0):.2f}, {flight.get('longitude', 0):.2f})")
                print(f"   ⬆️ Altitude: {flight.get('altitude', 0):.0f}m")
                print(f"   ⚡ Speed: {flight.get('velocity', 0):.0f}km/h")
                print(f"   🧭 Heading: {flight.get('heading', 0):.0f}°")
                print(f"   🕐 Time: {flight.get('timestamp', 'Unknown')}")
                print("-" * 50)
                
                # طباعة إحصائيات كل 10 رحلات
                if self.flight_count % 10 == 0:
                    self.print_stats()
                    
        except KeyboardInterrupt:
            print(f"\n🛑 {self.name} stopped")
            self.print_stats()
        finally:
            self.consumer.close()

if __name__ == "__main__":
    name = sys.argv[1] if len(sys.argv) > 1 else "Consumer1"
    consumer = FlightConsumer(name)
    consumer.run()